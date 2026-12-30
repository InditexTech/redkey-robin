// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"log/slog"
	"slices"
	"sync"

	"github.com/inditextech/redkey-robin/internal/panics"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// probeEach runs probe on every item in parallel, each bounded by membershipPeerOpTimeout, and returns what each one
// said, in the order of items. A probe that panics says false. One node that does not answer costs one timeout, however
// many there are (redkey-robin#237).
func probeEach[T any](
	ctx context.Context, logger *slog.Logger, component string, items []T, probe func(context.Context, T) bool,
) []bool {
	out := make([]bool, len(items))
	var wg sync.WaitGroup
	for i := range items {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer panics.Recover(logger, component)
			probeCtx, cancel := context.WithTimeout(ctx, membershipPeerOpTimeout)
			defer cancel()
			out[i] = probe(probeCtx, items[i])
		}(i)
	}
	wg.Wait()
	return out
}

// holdsACopy reports whether a replica holds a complete copy of the primary that it follows: its link is up and it is
// not loading a synchronization. A node that does not answer does not count as one.
func holdsACopy(ctx context.Context, c *redis.Client) bool {
	link, err := c.GetReplicaLink(ctx)
	return err == nil && link.Replica && link.LinkUp && !link.Syncing
}

// syncedFollowersFirst returns replicas with the followers of each primary that has more than replicasPerPrimary of them
// reordered, in the places that they had, so that the ones that hold a complete copy come first. planReplicaAssignments
// keeps the first followers of a primary and points the others at another one, which replaces their data: moving the
// first of the list could take away the only complete copy of a shard, and keep a replica that was attached a moment ago
// (redkey-robin#237). Among followers with the same copy, the ones on another node than the primary come first. The
// nodes are only asked when some primary has too many. The roles must be refreshed before.
func (cr *ClusterReconciler) syncedFollowersFirst(
	ctx context.Context, primaries, replicas []*redis.Node, replicasPerPrimary int, nodes placements,
) []*redis.Node {
	places := map[string][]int{}
	for i, r := range replicas {
		if r.IsReplica() {
			places[r.PrimaryID] = append(places[r.PrimaryID], i)
		}
	}
	out := slices.Clone(replicas)
	for _, p := range primaries {
		at := places[p.ID]
		if len(at) <= replicasPerPrimary {
			continue
		}
		followers := make([]*redis.Node, 0, len(at))
		for _, i := range at {
			followers = append(followers, replicas[i])
		}
		otherNode := make([]bool, len(followers))
		for i, f := range followers {
			otherNode[i] = nodes.apart(f.Addr, p.Addr)
		}
		followers = partition(followers, otherNode)
		synced := probeEach(ctx, cr.logger, panics.ReplicaSyncProbe, followers, func(ctx context.Context, n *redis.Node) bool {
			return holdsACopy(ctx, n.Client())
		})
		for i, n := range partition(followers, synced) {
			out[at[i]] = n
		}
	}
	return out
}

// syncedReplicasLast returns the replicas with the ones that hold a complete copy of their primary at the end, for the
// remediations that take the first ones that they find to move or to reset them (redkey-robin#237).
func (hr *HealthReconciler) syncedReplicasLast(ctx context.Context, replicas []replicaInfo, password string) []replicaInfo {
	incomplete := probeEach(ctx, hr.logger, panics.ReplicaSyncProbe, replicas, func(ctx context.Context, r replicaInfo) bool {
		client := hr.clientFactory(r.addr, password)
		defer func() { _ = client.Close() }()
		return !holdsACopy(ctx, client)
	})
	return partition(replicas, incomplete)
}

// partition returns the items whose flag is true followed by the others, each group in the order of items.
func partition[T any](items []T, first []bool) []T {
	out := make([]T, 0, len(items))
	for _, want := range []bool{true, false} {
		for i, item := range items {
			if first[i] == want {
				out = append(out, item)
			}
		}
	}
	return out
}

// pickSurplusReplicas chooses up to n replicas to turn into empty primaries (see remediatePrimaryDeficit), one at a time
// from the shard that has the most above replicasPerPrimary, the first of the list of that shard. A replica that follows
// a primary that is not in primaryIDs is the last resort: the primary may be a slot owner without an address, whose data
// that replica holds. Taking the first replicas of the list could reset the only one of a shard while another one had
// more than it needed (redkey-robin#237).
func pickSurplusReplicas(replicas []replicaInfo, primaryIDs map[string]string, replicasPerPrimary, n int) []replicaInfo {
	byPrimary := map[string][]replicaInfo{}
	var ids []string
	var unknown []replicaInfo
	for _, r := range replicas {
		if _, known := primaryIDs[r.primaryID]; !known {
			unknown = append(unknown, r)
			continue
		}
		if len(byPrimary[r.primaryID]) == 0 {
			ids = append(ids, r.primaryID)
		}
		byPrimary[r.primaryID] = append(byPrimary[r.primaryID], r)
	}
	var picked []replicaInfo
	for len(picked) < n {
		most := ""
		for _, id := range ids {
			if len(byPrimary[id]) > replicasPerPrimary && (most == "" || len(byPrimary[id]) > len(byPrimary[most])) {
				most = id
			}
		}
		if most == "" {
			break
		}
		picked = append(picked, byPrimary[most][0])
		byPrimary[most] = byPrimary[most][1:]
	}
	return append(picked, unknown[:min(len(unknown), n-len(picked))]...)
}
