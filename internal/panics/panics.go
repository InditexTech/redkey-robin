// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

// Package panics keeps a panic in Robin's reconcile loop or background goroutines from taking the process down.
//
// Robin is a polling loop that rebuilds its state from the live cluster on every cycle, so nothing survives a
// panicking cycle that could be corrupt, and what a crash destroys is the observability that is needed to diagnose
// it: the metrics server goes with the process, and a crash loop backs the pod off. A recovered panic is not hidden:
// it is logged at error level with the recovered value and the stack of the goroutine, and counted in
// redkey_robin_panics_total.
package panics

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// MetricName is the counter of recovered panics, by component.
const MetricName = "redkey_robin_panics_total"

// The components that recover panics, which is the value of the component label.
const (
	// Reconciler is the reconcile loop as a whole, supervised from main.
	Reconciler = "reconciler"
	// ReconcileCycle is one reconcile cycle: a panic fails the cycle and the loop goes on.
	ReconcileCycle = "reconcile-cycle"
	// MetricsCollector is the collection loop as a whole, supervised from main.
	MetricsCollector = "metrics-collector"
	// MetricsCycle is one collection cycle.
	MetricsCycle = "metrics-cycle"
	// MetricsServer is the metrics HTTP server as a whole, supervised from main.
	MetricsServer = "metrics-server"
	// MetricsHandler is one request to the metrics HTTP server.
	MetricsHandler = "metrics-handler"
	// MembershipForget, MembershipMeet and MembershipViews are the per-node fan-outs of membership healing.
	MembershipForget = "membership-forget"
	MembershipMeet   = "membership-meet"
	MembershipViews  = "membership-views"
	// SlotProbe and MasterProbe are the per-master probes that run before a rebalance or a cluster fix, and
	// FixWatchdog is the goroutine that watches the masters while a cluster fix runs.
	SlotProbe   = "slot-probe"
	MasterProbe = "master-probe"
	FixWatchdog = "cluster-fix-watchdog"
	// ReplicaFailoverRelease is the per-node fan-out that turns the automatic failover back on in the replicas that
	// have synced.
	ReplicaFailoverRelease = "replica-failover-release"
	// ReplicaSyncProbe is the per-node fan-out that asks which replicas hold a complete copy of their primary, to
	// choose the ones to move.
	ReplicaSyncProbe = "replica-sync-probe"
	// ScaleDownFailoverHold is the per-node fan-out that turns the automatic failover off in the nodes that a
	// scale-down is about to remove.
	ScaleDownFailoverHold = "scale-down-failover-hold"
)

var components = []string{
	Reconciler, ReconcileCycle, MetricsCollector, MetricsCycle, MetricsServer, MetricsHandler,
	MembershipForget, MembershipMeet, MembershipViews, SlotProbe, MasterProbe, FixWatchdog, ReplicaFailoverRelease,
	ReplicaSyncProbe, ScaleDownFailoverHold,
}

var total = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: MetricName,
	Help: "Panics recovered in the reconcile loop and in the background goroutines of Robin, by component. " +
		"Each one is also logged at error level with its stack.",
}, []string{"component"})

// Register adds the counter to reg with every component at 0, so that increase() and rate() work from the first
// panic. It must not be the resettable registry: its Reset would drop the counter.
func Register(reg prometheus.Registerer) error {
	if err := reg.Register(total); err != nil {
		return err
	}
	for _, component := range components {
		total.WithLabelValues(component)
	}
	return nil
}

// Count returns the panics recovered so far in a component.
func Count(component string) float64 {
	var m dto.Metric
	if err := total.WithLabelValues(component).Write(&m); err != nil {
		return 0
	}
	return m.GetCounter().GetValue()
}

// Error is what a recovered panic becomes when it has to travel as an error, for instance out of a goroutine
// that cannot return it. Supervise treats it as a panic of the function it runs.
type Error struct {
	Component string
	Value     any
}

func (e *Error) Error() string { return fmt.Sprintf("panic in %s: %v", e.Component, e.Value) }

// Recover is deferred (defer panics.Recover(logger, component)) at the start of a goroutine or of a unit of work.
// When it panics, the panic is logged at error level with the value and the stack, counted, and not propagated:
// the function the defer belongs to returns normally. The hooks run afterwards, in order, with the recovered
// value, to leave the unit of work in a defined state (set a result, release a waiter, cancel a context).
// Without a panic it does nothing. It must be the deferred function itself: recover() only works there.
func Recover(logger *slog.Logger, component string, onPanic ...func(value any)) {
	value := recover()
	if value == nil {
		return
	}
	stack := debug.Stack()
	total.WithLabelValues(component).Inc()
	if logger == nil {
		logger = slog.Default()
	}
	logger.Error("Recovered from a panic", "component", component, "panic", fmt.Sprint(value), "stack", string(stack))
	for _, hook := range onPanic {
		hook(value)
	}
}

// Supervise runs run until it returns, and starts it again after delay when it panics or returns an Error, so
// that a loop that panicked does not end for good while the process stays up. Any other result of run (an error
// that is not a panic, or nil) is returned as it is, and so is nil when ctx is done while it waits to restart.
// A panic of run is logged and counted once, like any other recovered panic.
func Supervise(
	ctx context.Context, logger *slog.Logger, component string, delay time.Duration, run func() error,
) error {
	if logger == nil {
		logger = slog.Default()
	}
	for {
		err := guarded(logger, component, run)
		var panicked *Error
		if !errors.As(err, &panicked) {
			return err
		}
		logger.Warn("Starting again after a panic", "component", component, "delay", delay.String())
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
	}
}

// guarded runs run and turns a panic of it into an Error.
func guarded(logger *slog.Logger, component string, run func() error) (err error) {
	defer Recover(logger, component, func(value any) {
		err = &Error{Component: component, Value: value}
	})
	return run()
}
