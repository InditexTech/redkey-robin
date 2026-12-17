// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package progress

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const threshold = 30 * time.Minute

var t0 = time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

func TestTrackerReportsNoProgressOnceTheThresholdPassesWithoutChange(t *testing.T) {
	var tr Tracker

	if s := tr.Observe(t0, "c-2", "a", threshold, false); s.Stalled || s.Idle != 0 {
		t.Fatalf("first observation: %+v, want progressing with no idle time", s)
	}
	if s := tr.Observe(t0.Add(threshold-time.Second), "c-2", "a", threshold, false); s.Stalled {
		t.Errorf("just before the threshold: %+v, want progressing", s)
	}
	s := tr.Observe(t0.Add(threshold), "c-2", "a", threshold, false)
	if !s.Stalled || !s.Since.Equal(t0) || s.Idle != threshold {
		t.Errorf("at the threshold: %+v, want stalled since %v after %v", s, t0, threshold)
	}
}

func TestTrackerAChangeIsProgress(t *testing.T) {
	for name, observe := range map[string]func(*Tracker, time.Time) State{
		"the fingerprint changes": func(tr *Tracker, now time.Time) State { return tr.Observe(now, "c-2", "b", threshold, false) },
		"the configuration changes": func(tr *Tracker, now time.Time) State {
			return tr.Observe(now, "c-3", "a", threshold, false)
		},
	} {
		t.Run(name, func(t *testing.T) {
			var tr Tracker
			tr.Observe(t0, "c-2", "a", threshold, false)
			stalledAt := t0.Add(threshold)
			if !tr.Observe(stalledAt, "c-2", "a", threshold, false).Stalled {
				t.Fatal("it did not stall without a change")
			}

			s := observe(&tr, stalledAt.Add(time.Minute))

			if s.Stalled || s.Idle != 0 || !s.Since.Equal(stalledAt.Add(time.Minute)) {
				t.Errorf("after the change: %+v, want progressing and the count started again", s)
			}
			if !tr.Observe(stalledAt.Add(time.Minute+threshold), tr.config, tr.fingerprint, threshold, false).Stalled {
				t.Error("it does not stall again when nothing else changes")
			}
		})
	}
}

// A restart of Robin must not hide a configuration that it had reported: the first observation keeps the report until
// something changes.
func TestTrackerKeepsAStallReportedBeforeItStartedWatching(t *testing.T) {
	var tr Tracker

	s := tr.Observe(t0, "c-2", "a", threshold, true)
	if !s.Stalled || !s.Since.IsZero() {
		t.Fatalf("first observation of a stalled configuration: %+v, want stalled with an unknown start", s)
	}
	if s := tr.Observe(t0.Add(time.Minute), "c-2", "a", threshold, true); !s.Stalled {
		t.Errorf("nothing changed: %+v, want it to stay stalled", s)
	}
	if s := tr.Observe(t0.Add(2*time.Minute), "c-2", "b", threshold, true); s.Stalled {
		t.Errorf("the fingerprint changed: %+v, want progressing", s)
	}
	if s := tr.Observe(t0.Add(3*time.Minute), "c-2", "b", threshold, false); s.Stalled {
		t.Errorf("after the change the report is no longer carried: %+v", s)
	}
}

func TestTrackerNeverReportsWithoutAThreshold(t *testing.T) {
	var tr Tracker

	tr.Observe(t0, "c-2", "a", 0, true)
	if s := tr.Observe(t0.Add(24*time.Hour), "c-2", "a", 0, true); s.Stalled {
		t.Errorf("with the report off: %+v, want progressing", s)
	}
}

func TestTrackerResetForgetsTheConfiguration(t *testing.T) {
	var tr Tracker
	tr.Observe(t0, "c-2", "a", threshold, false)

	tr.Reset()

	if s := tr.Observe(t0.Add(threshold), "c-2", "a", threshold, false); s.Stalled || s.Idle != 0 {
		t.Errorf("after Reset: %+v, want the count to start again", s)
	}
}

func TestGaugesFollowTheState(t *testing.T) {
	reg := prometheus.NewRegistry()
	if err := Register(reg); err != nil {
		t.Fatal(err)
	}
	if p, n := Gauges(); p != 1 || n != 0 {
		t.Errorf("registered: progressing %v, seconds %v, want the values of an idle Robin (1, 0)", p, n)
	}

	SetState(State{Stalled: true, Idle: 31 * time.Minute})
	if p, n := Gauges(); p != 0 || n != 1860 {
		t.Errorf("stalled: progressing %v, seconds %v, want 0 and 1860", p, n)
	}
	SetState(State{Idle: 5 * time.Second})
	if p, n := Gauges(); p != 1 || n != 5 {
		t.Errorf("moving: progressing %v, seconds %v, want 1 and 5", p, n)
	}
	SetIdle()
	if p, n := Gauges(); p != 1 || n != 0 {
		t.Errorf("idle: progressing %v, seconds %v, want 1 and 0", p, n)
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, f := range families {
		names[f.GetName()] = true
	}
	for _, want := range []string{ProgressingMetricName, NoProgressSecondsMetricName} {
		if !names[want] {
			t.Errorf("the registry does not expose %s", want)
		}
	}
}
