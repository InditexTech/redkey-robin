// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"time"

	"github.com/inditextech/redkey-robin/internal/health"
)

const (
	// replicaLinkGrace is how long a replica's link may stay down, with nothing else wrong, before
	// Robin points it at its primary again. A primary that is restarting or loading a large dataset
	// is unreachable for a while and its replicas reconnect by themselves, so acting earlier would
	// only restart their attempts.
	replicaLinkGrace = 30 * time.Second
	// replicaRelinkRetry is the least time between two re-attachments of the same replica.
	replicaRelinkRetry = 10 * time.Second
)

// linkTrack is what Robin remembers of a replica whose link is down.
type linkTrack struct {
	downSince  time.Time
	lastRelink time.Time
}

// replicaRelinker decides when a replica whose link is down must be pointed at its primary again with
// CLUSTER REPLICATE, which makes Redis read the primary's current address. A replica that follows an
// address its primary left (its pod was recreated with the same node ID and another IP) never
// recovers by itself, and there is no sign of it in the cluster view, so it is re-attached at once.
// Otherwise the link has to stay down for replicaLinkGrace. A replica that is loading a full
// synchronization is left alone. The zero value is ready to use.
type replicaRelinker struct {
	track map[string]*linkTrack
}

// due returns the issues that must be re-attached now and forgets the replicas that are no longer
// in the list, because they recovered or went away.
func (r *replicaRelinker) due(issues []health.ReplicaIssue, now time.Time) []health.ReplicaIssue {
	if r.track == nil {
		r.track = map[string]*linkTrack{}
	}
	current := make(map[string]struct{}, len(issues))
	var due []health.ReplicaIssue
	for _, issue := range issues {
		current[issue.ID] = struct{}{}
		t := r.track[issue.ID]
		if t == nil {
			t = &linkTrack{downSince: now}
			r.track[issue.ID] = t
		}
		if issue.Syncing {
			t.downSince = now
			continue
		}
		if issue.MasterID == "" || now.Sub(t.lastRelink) < replicaRelinkRetry && !t.lastRelink.IsZero() {
			continue
		}
		if issue.Stale || now.Sub(t.downSince) >= replicaLinkGrace {
			t.lastRelink = now
			due = append(due, issue)
		}
	}
	for id := range r.track {
		if _, ok := current[id]; !ok {
			delete(r.track, id)
		}
	}
	return due
}
