// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"syscall"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/inditextech/redkey-robin/internal/redis"
)

// The level of a log line says who has to act. ERROR is for what needs a person: a state that Robin does not know how
// to leave, or a failure that it does not retry. A failure that the next cycle retries, under the faults that Robin
// expects (a pod deleted during a rebalance, a node that does not answer), is a WARN, and a wait is an INFO. An
// operation that does not complete is reported by the Progressing condition (NoProgress, redkey-robin#42), and the
// health of the cluster by its health conditions, not by the level of a log line (redkey-robin#174).

// podNotServingError is the error of a cycle that needs a pod that is not there or has no address yet, for instance
// one that a fault has just deleted: the next cycle sees its replacement.
type podNotServingError struct{ name string }

func (e podNotServingError) Error() string {
	return fmt.Sprintf("pod %s not found or has no IP", e.name)
}

// podWillNotAnswerError is the error of a cycle that needs the Redis node of a pod that will not answer again at the
// address Robin has: the pod is gone, is being deleted or has another IP, or its Redis container was restarted in
// place and the restart guard keeps Redis stopped until Robin recreates the pod (redkey-robin#138). The next cycle
// recreates the pod or sees its replacement, so it is a failure that is retried, not one that needs a person.
type podWillNotAnswerError struct{ reason string }

func (e podWillNotAnswerError) Error() string { return e.reason }

// retriedError marks an error as a failure that the next cycle retries by design.
type retriedError struct{ err error }

func (e retriedError) Error() string { return e.err.Error() }
func (e retriedError) Unwrap() error { return e.err }

// retried marks err as a failure that the next cycle retries, so that it is logged as a WARN where it ends the cycle.
func retried(err error) error {
	if err == nil {
		return nil
	}
	return retriedError{err: err}
}

// cycleErrorLevel is the level of an error that ends a reconcile cycle or a step of it.
func cycleErrorLevel(err error) slog.Level {
	var notServing podNotServingError
	var willNotAnswer podWillNotAnswerError
	var again retriedError
	switch {
	case errors.Is(err, context.Canceled), errors.As(err, &notServing), errors.Is(err, redis.ErrMigrationsInProgress):
		// Robin is stopping, waits for a pod, or waits for a slot migration in progress (redkey-robin#175).
		return slog.LevelInfo
	case apierrors.IsConflict(err), errors.As(err, &willNotAnswer), errors.As(err, &again), nodeUnreachable(err):
		// Another writer updated the object meanwhile (redkey-robin#168), a node that cannot answer is about to be
		// replaced (redkey-robin#188), the next cycle retries it, or a node that a fault has just killed refused the
		// connection (redkey-robin#218).
		return slog.LevelWarn
	}
	return slog.LevelError
}

// nodeUnreachable reports whether err is a network failure reaching a Redis node: it refused the connection, reset it,
// closed it or did not answer in time. It is what a pod that a fault has just killed or restarted does to the cycle that
// still has its address, and the next cycle sees its replacement; a node that stays unreachable is reported by the
// Progressing condition. An error of the Kubernetes API (an HTTP client, whose errors are a *url.Error) is not one: an API
// server that does not answer is not a pod that is gone.
func nodeUnreachable(err error) bool {
	var apiErr *url.Error
	if err == nil || errors.As(err, &apiErr) {
		return false
	}
	for _, cause := range []error{
		syscall.ECONNREFUSED, syscall.ECONNRESET, syscall.EPIPE, syscall.ETIMEDOUT,
		io.EOF, io.ErrUnexpectedEOF, context.DeadlineExceeded,
	} {
		if errors.Is(err, cause) {
			return true
		}
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

// logCycleError logs the error that ends a reconcile cycle at the level of cycleErrorLevel.
func logCycleError(ctx context.Context, logger *slog.Logger, msg string, err error) {
	logger.Log(ctx, cycleErrorLevel(err), msg, "error", err)
}

// logRetried logs a failure that the next cycle retries: a WARN, or an INFO when it is a wait or Robin is stopping.
func logRetried(ctx context.Context, logger *slog.Logger, msg string, err error) {
	logger.Log(ctx, cycleErrorLevel(retried(err)), msg, "error", err)
}
