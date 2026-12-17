// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

// Package progress tells whether the configuration that Robin is applying moves forward.
//
// Robin never abandons an operation because it takes long: there is no timeout that fits a 20-shard upgrade with large
// datasets and a typo in an image tag (redkey-robin#42). What it does is say it, so that it can be seen and alerted on:
// the Progressing condition of the RedkeyConfig and the two gauges of this package. A Tracker decides when an
// operation has made no progress, from a fingerprint of everything that can change while it moves forward.
package progress

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

const (
	// ProgressingMetricName is 1 while the configuration being applied makes progress or none is being applied, and 0
	// when it has made no progress for the threshold, so an alert on 0 is enough.
	ProgressingMetricName = "redkey_robin_config_progressing"
	// NoProgressSecondsMetricName is the time since the configuration being applied last made progress, 0 when no
	// configuration is being applied.
	NoProgressSecondsMetricName = "redkey_robin_config_no_progress_seconds"
)

var (
	progressing = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: ProgressingMetricName,
		Help: "1 while the configuration that Robin is applying makes progress or none is being applied, 0 when it has " +
			"made no progress for the configured threshold.",
	})
	noProgressSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: NoProgressSecondsMetricName,
		Help: "Seconds since the configuration that Robin is applying last made progress; 0 when none is being applied.",
	})
)

// Register adds the gauges to reg, with the values of an idle Robin. It must not be the resettable registry: its Reset
// would drop them.
func Register(reg prometheus.Registerer) error {
	if err := reg.Register(progressing); err != nil {
		return err
	}
	if err := reg.Register(noProgressSeconds); err != nil {
		return err
	}
	SetIdle()
	return nil
}

// SetIdle publishes that no configuration is being applied.
func SetIdle() {
	progressing.Set(1)
	noProgressSeconds.Set(0)
}

// SetState publishes the state of the configuration that is being applied.
func SetState(s State) {
	if s.Stalled {
		progressing.Set(0)
	} else {
		progressing.Set(1)
	}
	noProgressSeconds.Set(s.Idle.Seconds())
}

// Gauges returns the published values, to be read by the tests.
func Gauges() (progressingValue, noProgressSecondsValue float64) {
	return read(progressing), read(noProgressSeconds)
}

func read(g prometheus.Gauge) float64 {
	var m dto.Metric
	if err := g.Write(&m); err != nil {
		return 0
	}
	return m.GetGauge().GetValue()
}

// State is what a Tracker says about the configuration being applied.
type State struct {
	// Stalled is true when it has made no progress for the threshold, or when it was already reported as stalled before
	// Robin started to watch it (a restart must not hide it).
	Stalled bool
	// Since is when it last made progress. It is zero when Robin does not know, that is, when it was already stalled
	// at the first observation.
	Since time.Time
	// Idle is the time since it last made progress, as far as Robin has watched it.
	Idle time.Duration
}

// Tracker remembers the fingerprint of the configuration being applied and when it last changed. It is used by the
// reconcile loop alone, so it has no lock.
type Tracker struct {
	config      string
	fingerprint string
	since       time.Time
	carried     bool
}

// Observe records one cycle of the configuration, identified by config, with the fingerprint of everything that moves
// when it makes progress. A change of the configuration or of the fingerprint is progress and starts the count again.
// alreadyStalled is whether the configuration was reported as stalled before this observation: on the first
// observation of a configuration, after a restart of Robin, it keeps the report until something changes, instead of
// flipping to progressing for the lack of a history. A threshold of zero or less turns the detection off.
func (t *Tracker) Observe(now time.Time, config, fingerprint string, threshold time.Duration, alreadyStalled bool) State {
	if t.config != config || t.fingerprint != fingerprint {
		first := t.config != config
		t.config, t.fingerprint, t.since = config, fingerprint, now
		t.carried = first && alreadyStalled
	}
	idle := now.Sub(t.since)
	since := t.since
	if t.carried {
		since = time.Time{}
	}
	return State{
		Stalled: threshold > 0 && (t.carried || idle >= threshold),
		Since:   since,
		Idle:    idle,
	}
}

// Reset forgets the configuration, when none is being applied any more.
func (t *Tracker) Reset() {
	*t = Tracker{}
}
