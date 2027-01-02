// SPDX-FileCopyrightText: 2027 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"log/slog"
	"slices"

	"github.com/inditextech/redkey-robin/internal/redis"
)

// waitForFormerPrimary reports whether a scale has to wait because a primary that is cut off from the cluster does not
// know yet that its shard has another one. Each node says which slots it owns, so a plan made meanwhile counts that
// shard twice: a scale-down took the one that served it for a surplus primary and drained it (redkey-robin#267). The
// node follows the new primary as soon as the cluster reaches it again.
func (cr *ClusterReconciler) waitForFormerPrimary(ctx context.Context, nodes []*redis.Node) bool {
	former, owners := formerPrimary(nodes)
	if former == nil {
		return false
	}
	cr.waitFor(ctx, slog.LevelInfo, "A primary that is cut off still claims slots that others have taken over, "+
		"waiting for it to rejoin the cluster", "node", former.Name, "slots", former.Slots, "owners", owners)
	return true
}

// formerPrimary returns the first primary all of whose slots are claimed by others with a higher config epoch, which is
// what gives Redis the owner, and the names of those others. It returns nil when there is none.
func formerPrimary(nodes []*redis.Node) (former *redis.Node, owners []string) {
	for _, n := range nodes {
		ranges := redis.OwnedSlotRanges(n.Slots)
		if !n.IsPrimary() || len(ranges) == 0 {
			continue
		}
		owners = nil
		taken := make([]bool, clusterTotalSlots)
		for _, other := range nodes {
			if !other.IsPrimary() || other.ConfigEpoch <= n.ConfigEpoch {
				continue
			}
			claims := redis.OwnedSlotRanges(other.Slots)
			for _, r := range claims {
				for s := r.Start; s <= r.End; s++ {
					taken[s] = true
				}
			}
			if slices.ContainsFunc(claims, func(c redis.SlotRange) bool {
				return slices.ContainsFunc(ranges, func(r redis.SlotRange) bool { return c.Start <= r.End && r.Start <= c.End })
			}) {
				owners = append(owners, other.Name)
			}
		}
		free := func(r redis.SlotRange) bool { return slices.Contains(taken[r.Start:r.End+1], false) }
		if !slices.ContainsFunc(ranges, free) {
			return n, owners
		}
	}
	return nil, nil
}
