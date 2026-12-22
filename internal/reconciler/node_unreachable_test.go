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
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/inditextech/redkey-robin/internal/redis"
)

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func dialFailure(cause error) error {
	return &net.OpError{Op: "dial", Net: "tcp", Err: &os.SyscallError{Syscall: "connect", Err: cause}}
}

// redkey-robin#218: a node that a fault has just killed refuses the connection of the cycle that still has its address,
// and the next cycle sees its replacement. It is a WARN where it ends the cycle (run 51038707146, an ERROR in round 88 of
// the 4 h soak with replicas), but an API server that does not answer is not a pod that is gone and stays an ERROR.
func TestCycleErrorLevelOfAFailureToReachANode(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want slog.Level
	}{
		{"a refused connection", fmt.Errorf("meeting nodes during upgrade scale up: %w", dialFailure(syscall.ECONNREFUSED)),
			slog.LevelWarn},
		{"a reset connection", fmt.Errorf("verifying cluster: %w", dialFailure(syscall.ECONNRESET)), slog.LevelWarn},
		{"a broken pipe", fmt.Errorf("assigning slots: %w", syscall.EPIPE), slog.LevelWarn},
		{"a connection that the node closed", fmt.Errorf("reading the reply: %w", io.EOF), slog.LevelWarn},
		{"a reply cut in the middle", fmt.Errorf("reading the reply: %w", io.ErrUnexpectedEOF), slog.LevelWarn},
		{"a node that did not answer in time", fmt.Errorf("getting cluster nodes: %w", timeoutError{}), slog.LevelWarn},
		{"a command that ran out of time", fmt.Errorf("checking gossip: %w", context.DeadlineExceeded), slog.LevelWarn},
		{"the Kubernetes API refusing the connection", fmt.Errorf("scaling up for rolling upgrade: %w",
			&url.Error{Op: "Get", URL: "https://10.96.0.1:443/apis/apps/v1", Err: dialFailure(syscall.ECONNREFUSED)}),
			slog.LevelError},
		{"the Kubernetes API that does not answer in time", fmt.Errorf("getting owner: %w",
			&url.Error{Op: "Get", URL: "https://10.96.0.1:443/apis/redkey", Err: context.DeadlineExceeded}), slog.LevelError},
		{"an error that nothing expects", errors.New("the slots do not add up"), slog.LevelError},
		{"no error", nil, slog.LevelError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := cycleErrorLevel(tc.err); got != tc.want {
				t.Errorf("cycleErrorLevel(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// The error that Robin gets from a node that is gone has to be one that nodeUnreachable recognizes: this is the one that
// the client returns for a CLUSTER MEET to a port that nobody listens on, wrapped as the upgrade does.
func TestACommandToAPortThatNobodyListensOnIsAWarn(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	client := redis.NewClient(addr, "")
	defer func() { _ = client.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = client.ClusterMeet(ctx, "10.0.0.1", redis.DefaultPort)
	if err == nil {
		t.Fatal("a command to a port that nobody listens on did not fail")
	}

	wrapped := fmt.Errorf("meeting nodes during upgrade scale up: node a meeting b: %w", err)
	if got := cycleErrorLevel(wrapped); got != slog.LevelWarn {
		t.Errorf("cycleErrorLevel(%v) = %v, want WARN", wrapped, got)
	}
}
