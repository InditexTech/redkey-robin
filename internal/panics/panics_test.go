// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package panics

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func bufferLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, nil)), &buf
}

func explode() { panic("boom") }

func TestRecoverLogsWithTheStackCountsAndDoesNotPropagate(t *testing.T) {
	logger, logs := bufferLogger()
	before := Count(ReconcileCycle)

	func() {
		defer Recover(logger, ReconcileCycle)
		explode()
	}()

	out := logs.String()
	for _, want := range []string{"level=ERROR", "component=reconcile-cycle", "panic=boom", "explode", "panics_test.go"} {
		if !strings.Contains(out, want) {
			t.Errorf("the log does not say %q:\n%s", want, out)
		}
	}
	if got := Count(ReconcileCycle) - before; got != 1 {
		t.Errorf("the counter grew by %v, want 1", got)
	}
}

func TestRecoverRunsTheHooksWithTheValue(t *testing.T) {
	logger, _ := bufferLogger()
	var seen []any

	func() {
		defer Recover(logger, MetricsCycle, func(v any) { seen = append(seen, v) }, func(v any) { seen = append(seen, "again") })
		panic(errors.New("bad"))
	}()

	if len(seen) != 2 || seen[0].(error).Error() != "bad" || seen[1] != "again" {
		t.Errorf("hooks saw %v, want the value and then the second hook", seen)
	}
}

func TestRecoverDoesNothingWithoutAPanic(t *testing.T) {
	logger, logs := bufferLogger()
	before := Count(MetricsServer)
	called := false

	func() {
		defer Recover(logger, MetricsServer, func(any) { called = true })
	}()

	if logs.Len() != 0 || called || Count(MetricsServer) != before {
		t.Errorf("a function that did not panic logged %q, ran a hook (%v) or counted", logs.String(), called)
	}
}

// A nil panic value is still a panic: since Go 1.21 it is a *runtime.PanicNilError.
func TestRecoverCatchesPanicNil(t *testing.T) {
	logger, logs := bufferLogger()

	func() {
		defer Recover(logger, MetricsHandler)
		panic(nil)
	}()

	if !strings.Contains(logs.String(), "level=ERROR") {
		t.Errorf("panic(nil) was not recovered and logged: %q", logs.String())
	}
}

func TestRegisterExposesEveryComponentAtZero(t *testing.T) {
	reg := prometheus.NewRegistry()
	if err := Register(reg); err != nil {
		t.Fatal(err)
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if len(families) != 1 || families[0].GetName() != MetricName || len(families[0].GetMetric()) != len(components) {
		t.Fatalf("exposed %d families, want %s with %d components", len(families), MetricName, len(components))
	}
}

func TestSuperviseStartsAgainAfterAPanicAndReturnsWhenRunFinishes(t *testing.T) {
	logger, _ := bufferLogger()
	before := Count(Reconciler)
	runs := 0

	err := Supervise(context.Background(), logger, Reconciler, time.Millisecond, func() error {
		runs++
		if runs < 3 {
			panic("again")
		}
		return nil
	})

	if err != nil || runs != 3 {
		t.Fatalf("got %v after %d runs, want nil after 3", err, runs)
	}
	if got := Count(Reconciler) - before; got != 2 {
		t.Errorf("the counter grew by %v, want one per panic (2)", got)
	}
}

func TestSuperviseDoesNotStartAgainAfterAnOrdinaryError(t *testing.T) {
	logger, _ := bufferLogger()
	boom := errors.New("listen failed")
	runs := 0

	err := Supervise(context.Background(), logger, MetricsServer, time.Millisecond, func() error {
		runs++
		return boom
	})

	if !errors.Is(err, boom) || runs != 1 {
		t.Errorf("got %v after %d runs, want the error after 1", err, runs)
	}
}

// A goroutine that cannot return a panic reports it as an Error: the supervisor treats it like a panic of its own.
func TestSuperviseStartsAgainAfterAnErrorThatIsAPanic(t *testing.T) {
	logger, _ := bufferLogger()
	runs := 0

	err := Supervise(context.Background(), logger, MetricsServer, time.Millisecond, func() error {
		runs++
		if runs == 1 {
			return &Error{Component: MetricsServer, Value: "boom"}
		}
		return nil
	})

	if err != nil || runs != 2 {
		t.Errorf("got %v after %d runs, want nil after 2", err, runs)
	}
}

func TestSuperviseStopsWaitingWhenTheContextIsDone(t *testing.T) {
	logger, _ := bufferLogger()
	ctx, cancel := context.WithCancel(context.Background())
	runs := 0

	done := make(chan error, 1)
	go func() {
		done <- Supervise(ctx, logger, Reconciler, time.Hour, func() error {
			runs++
			panic("boom")
		})
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil || runs != 1 {
			t.Errorf("got %v after %d runs, want nil after 1", err, runs)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Supervise kept waiting to start again after the context was done")
	}
}
