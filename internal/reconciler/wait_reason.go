// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
)

// waitReason is what the operation in progress waited for, or was blocked by, in the last cycle. The message of a
// configuration that makes no progress says it (redkey-robin#149): every pod can be Ready while Robin waits for a
// pod that does not answer, or an upgrade is blocked, and the message only said to look at the logs. It has no times
// in it, so that the message does not change while the reason does not.
type waitReason struct {
	kind string // waiting, blocked or failed
	text string
}

const (
	waitKindWaiting = "waiting"
	waitKindBlocked = "blocked"
	waitKindFailed  = "failed"
)

func (w waitReason) empty() bool { return w.text == "" }

// String is the part of the message of a configuration that makes no progress that says why.
func (w waitReason) String() string {
	switch w.kind {
	case waitKindBlocked:
		return "Robin is blocked: " + w.text
	case waitKindFailed:
		return "the last cycle of Robin failed: " + w.text
	}
	return "Robin is waiting: " + w.text
}

// cycleWaitReason is the reason of a cycle that ended with err: a failure that is retried or a wait is something
// Robin waits for, anything else a failure.
func cycleWaitReason(err error) waitReason {
	kind := waitKindWaiting
	if cycleErrorLevel(err) >= slog.LevelError {
		kind = waitKindFailed
	}
	return waitReason{kind: kind, text: firstLine(err.Error())}
}

// firstLine is the first line of s: an error with the output of redis-cli goes on with lines that change.
func firstLine(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	return strings.TrimSpace(line)
}

// describeWait turns a log line of a wait ("Not all nodes available for scale up, will retry", "available", 4, ...)
// into the reason of the wait: "Not all nodes available for scale up (available 4, ...)".
func describeWait(msg string, args ...any) string {
	text := strings.TrimSuffix(msg, ", will retry")
	var attrs []string
	for i := 0; i+1 < len(args); i += 2 {
		value := args[i+1]
		if err, ok := value.(error); ok {
			value = firstLine(err.Error())
		}
		attrs = append(attrs, fmt.Sprintf("%v %v", args[i], value))
	}
	if len(attrs) > 0 {
		text += " (" + strings.Join(attrs, ", ") + ")"
	}
	return text
}

// waitFor logs a wait of the operation in progress, which the next cycle retries, and keeps it as the reason of the
// cycle.
func (cr *ClusterReconciler) waitFor(ctx context.Context, level slog.Level, msg string, args ...any) {
	cr.logger.Log(ctx, level, msg, args...)
	cr.waitReason = waitReason{kind: waitKindWaiting, text: describeWait(msg, args...)}
}

// retryLater logs a failure of the operation in progress that the next cycle retries (logRetried), and keeps it as the
// reason of the cycle.
func (cr *ClusterReconciler) retryLater(ctx context.Context, msg string, err error) {
	logRetried(ctx, cr.logger, msg, err)
	cr.waitReason = waitReason{kind: waitKindWaiting, text: describeWait(msg, "error", err)}
}
