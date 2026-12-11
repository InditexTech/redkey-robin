// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"testing"
	"time"

	"github.com/inditextech/redkey-robin/internal/health"
)

func issue(stale, syncing bool) health.ReplicaIssue {
	return health.ReplicaIssue{ID: "a", MasterID: "p", Stale: stale, Syncing: syncing}
}

func TestReplicaRelinker(t *testing.T) {
	t0 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	t.Run("a stale target is re-attached at once, and not again before the retry time", func(t *testing.T) {
		var r replicaRelinker
		if got := r.due([]health.ReplicaIssue{issue(true, false)}, t0); len(got) != 1 {
			t.Fatalf("a stale replica must be re-attached at once, got %v", got)
		}
		if got := r.due([]health.ReplicaIssue{issue(true, false)}, t0.Add(5*time.Second)); len(got) != 0 {
			t.Fatalf("a replica must not be re-attached twice within the retry time, got %v", got)
		}
		if got := r.due([]health.ReplicaIssue{issue(true, false)}, t0.Add(replicaRelinkRetry)); len(got) != 1 {
			t.Fatalf("a replica that is still stale after the retry time must be re-attached, got %v", got)
		}
	})

	t.Run("a link that is down waits for the grace period", func(t *testing.T) {
		var r replicaRelinker
		for _, at := range []time.Duration{0, 10 * time.Second, replicaLinkGrace - time.Second} {
			if got := r.due([]health.ReplicaIssue{issue(false, false)}, t0.Add(at)); len(got) != 0 {
				t.Fatalf("a replica down for %s must not be re-attached yet, got %v", at, got)
			}
		}
		if got := r.due([]health.ReplicaIssue{issue(false, false)}, t0.Add(replicaLinkGrace)); len(got) != 1 {
			t.Fatalf("a replica down for the grace period must be re-attached, got %v", got)
		}
		if got := r.due([]health.ReplicaIssue{issue(false, false)}, t0.Add(replicaLinkGrace+replicaRelinkRetry-time.Second)); len(got) != 0 {
			t.Fatalf("a replica must not be re-attached twice within the retry time, got %v", got)
		}
	})

	t.Run("a synchronization restarts the grace period", func(t *testing.T) {
		var r replicaRelinker
		r.due([]health.ReplicaIssue{issue(false, false)}, t0)
		r.due([]health.ReplicaIssue{issue(false, true)}, t0.Add(25*time.Second))
		if got := r.due([]health.ReplicaIssue{issue(false, false)}, t0.Add(40*time.Second)); len(got) != 0 {
			t.Fatalf("the grace period starts again after a synchronization, got %v", got)
		}
		if got := r.due([]health.ReplicaIssue{issue(true, true)}, t0.Add(41*time.Second)); len(got) != 0 {
			t.Fatalf("a replica loading a synchronization is never touched, got %v", got)
		}
	})

	t.Run("a replica that recovered is forgotten", func(t *testing.T) {
		var r replicaRelinker
		r.due([]health.ReplicaIssue{issue(false, false)}, t0)
		r.due(nil, t0.Add(20*time.Second))
		if got := r.due([]health.ReplicaIssue{issue(false, false)}, t0.Add(40*time.Second)); len(got) != 0 {
			t.Fatalf("a replica that went down again starts a new grace period, got %v", got)
		}
	})

	t.Run("a replica without a known primary is not touched", func(t *testing.T) {
		var r replicaRelinker
		orphan := health.ReplicaIssue{ID: "a", Stale: true}
		if got := r.due([]health.ReplicaIssue{orphan}, t0); len(got) != 0 {
			t.Fatalf("expected nothing to do, got %v", got)
		}
	})
}
