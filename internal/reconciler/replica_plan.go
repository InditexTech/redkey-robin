// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import "github.com/inditextech/redkey-robin/internal/redis"

// replicaAssignment pairs a replica with the primary it must follow.
type replicaAssignment struct {
	replica *redis.Node
	primary *redis.Node
}

// planReplicaAssignments decides which primary each replica follows so that every primary has
// replicasPerPrimary replicas. A replica that already follows one of the primaries keeps it, as long
// as that primary has room: pointing a replica at another primary wipes its data with a full
// resynchronization from the new one, which is how an attach that ignored the current relationships
// destroyed the only copy of a shard when a primary had just been replaced. The other replicas fill
// the primaries that are short, on another node than theirs when they can be (see matchApart) and in
// order. The roles must be refreshed (IsReplica and PrimaryID) before calling it.
func planReplicaAssignments(
	primaries, replicas []*redis.Node, replicasPerPrimary int, nodes placements,
) []replicaAssignment {
	if len(primaries) == 0 || replicasPerPrimary <= 0 {
		return nil
	}
	byID := make(map[string]int, len(primaries))
	for i, p := range primaries {
		byID[p.ID] = i
	}
	count := make([]int, len(primaries))
	target := make([]int, len(replicas))
	for i := range target {
		target[i] = -1
	}

	// Replicas that already follow one of the primaries stay with it while it has room.
	for i, r := range replicas {
		if !r.IsReplica() {
			continue
		}
		if p, ok := byID[r.PrimaryID]; ok && count[p] < replicasPerPrimary {
			target[i] = p
			count[p]++
		}
	}

	// The rest fill the primaries that have room.
	var free, slots []int
	for i := range replicas {
		if target[i] < 0 {
			free = append(free, i)
		}
	}
	for p := range primaries {
		for range replicasPerPrimary - count[p] {
			slots = append(slots, p)
		}
	}
	slotOf := matchApart(len(free), len(slots), len(slots), func(r, s int) bool {
		return nodes.apart(replicas[free[r]].Addr, primaries[slots[s]].Addr)
	})
	for r, s := range slotOf {
		if s >= 0 {
			target[free[r]] = slots[s]
		}
	}

	// When no primary has room, a replica that follows one of them stays where it is and any other goes
	// to the last primary.
	for i, r := range replicas {
		switch {
		case target[i] >= 0:
		case r.IsReplica() && hasPrimary(byID, r.PrimaryID):
			target[i] = byID[r.PrimaryID]
		default:
			target[i] = len(primaries) - 1
		}
	}

	out := make([]replicaAssignment, len(replicas))
	for i, r := range replicas {
		out[i] = replicaAssignment{replica: r, primary: primaries[target[i]]}
	}
	return out
}

func hasPrimary(byID map[string]int, id string) bool {
	_, ok := byID[id]
	return ok
}
