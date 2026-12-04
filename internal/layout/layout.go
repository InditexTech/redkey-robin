// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

// Package layout plans how to bring a Redis cluster back to the ordinal layout the Rolling N+1
// upgrade relies on: the primaries at ordinals 0..P-1 and the replicas of primary p at ordinals
// P+p*R .. P+p*R+R-1.
//
// A failover (for example a Kubernetes node drain) promotes a replica and leaves the roles
// swapped: the primary ordinal becomes a replica and one of its replica ordinals owns the slots.
// The upgrade decides which node to drain, which replicas to recycle and where to move the slots
// by ordinal, so it must restore the layout before acting on it. The plan only uses coordinated
// failovers (CLUSTER FAILOVER, no acknowledged write lost) and CLUSTER REPLICATE on nodes without
// slots, so applying it never destroys data.
package layout

import (
	"fmt"
	"slices"
	"strings"

	"github.com/inditextech/redkey-robin/internal/redis"
)

// Node is a cluster member as it sees itself: the "myself" entry of its own CLUSTER NODES. A
// node's own view of its role, its primary and its slots is authoritative and never lags behind
// gossip.
type Node struct {
	ID       string
	Master   bool
	MasterID string // primary the node replicates; empty for a primary
	Slots    string // slot field of the node's own CLUSTER NODES entry
}

// FromSelf builds a Node from the "myself" entry of a node's CLUSTER NODES.
func FromSelf(n redis.ClusterNode) Node {
	master := slices.Contains(strings.Split(n.Flags, ","), "master")
	masterID := ""
	if !master && n.Primary != "-" {
		masterID = n.Primary
	}
	return Node{ID: n.ID, Master: master, MasterID: masterID, Slots: n.Slots}
}

// HoldsSlots reports whether the node may hold data that no other node has: it owns a slot, or it
// is importing one (MIGRATE may already have moved keys of a slot it does not own yet). It is the
// check used before resetting, deleting or forgetting a node. A migrating marker on a node that no
// longer owns the slot does not count: Redis only accepts it on the owner, so it is left over from
// an interrupted reshard after every key was migrated and the destination took the slot.
func (n Node) HoldsSlots() bool {
	return redis.OwnsSlots(n.Slots) || n.importing()
}

// ServesSlots reports whether the node is a primary that owns at least one slot.
func (n Node) ServesSlots() bool {
	return n.Master && redis.OwnsSlots(n.Slots)
}

// importing reports whether the node is importing a slot ("[slot-<-id]").
func (n Node) importing() bool {
	return strings.Contains(n.Slots, "-<-")
}

// migrationInProgress reports whether the node takes part in a live slot migration: it imports a
// slot, or it owns a slot it is migrating ("[slot->-id]").
func (n Node) migrationInProgress() bool {
	return n.importing() || (redis.OwnsSlots(n.Slots) && strings.Contains(n.Slots, "->-"))
}

// ActionKind is the kind of a layout action.
type ActionKind string

const (
	// ActionFailover promotes a replica with a coordinated CLUSTER FAILOVER.
	ActionFailover ActionKind = "failover"
	// ActionReplicate attaches a node without slots to another primary with CLUSTER REPLICATE.
	ActionReplicate ActionKind = "replicate"
)

// Action is a single step towards the canonical layout.
type Action struct {
	Kind     ActionKind
	Ordinal  int
	TargetID string // primary to replicate (ActionReplicate only)
	Reason   string
}

// Plan is the result of PlanCanonical.
type Plan struct {
	// Canonical is true when the cluster already follows the ordinal layout.
	Canonical bool
	// Blocked explains why the layout cannot be restored safely right now. Callers must wait.
	Blocked string
	// Actions are the next steps. Callers apply them in order and plan again on fresh state,
	// because each step changes the topology the following plan is based on.
	Actions []Action
}

// ReplicaOrdinals returns the ordinals of the replicas of the primary at ordinal p.
func ReplicaOrdinals(p, primaries, replicasPerPrimary int) []int {
	ordinals := make([]int, 0, replicasPerPrimary)
	for r := range replicasPerPrimary {
		ordinals = append(ordinals, primaries+p*replicasPerPrimary+r)
	}
	return ordinals
}

// IsCanonical reports whether every primary ordinal is a primary serving slots and every replica
// ordinal replicates its primary ordinal. Missing ordinals make the layout non-canonical.
func IsCanonical(nodes map[int]Node, primaries, replicasPerPrimary int) bool {
	for p := range primaries {
		primary, ok := nodes[p]
		if !ok || !primary.ServesSlots() {
			return false
		}
		for _, j := range ReplicaOrdinals(p, primaries, replicasPerPrimary) {
			replica, ok := nodes[j]
			if !ok || replica.Master || replica.MasterID != primary.ID {
				return false
			}
		}
	}
	return true
}

// ReclaimAction returns the next step that gives the node at ordinal back the shard a failover moved
// to one of its own replica ordinals (ownReplicas): a coordinated failover when the node already
// replicates that replica ordinal (persistent pods keep their identity and rejoin as its replica),
// or CLUSTER REPLICATE to it when the node holds no slots (an ephemeral pod rejoins as an empty
// primary); the failover follows on a later call, once the node is in sync. ok is false when no own
// replica ordinal serves slots, or when the node holds slots itself.
//
// A node emptied by the upgrade never matches: its own replicas never serve slots unless a failover
// moved its shard to them.
func ReclaimAction(ordinal int, node Node, ownReplicas []Node) (Action, bool) {
	if node.HoldsSlots() {
		return Action{}, false
	}
	for _, r := range ownReplicas {
		if !r.ServesSlots() {
			continue
		}
		if !node.Master && node.MasterID == r.ID {
			return Action{
				Kind:    ActionFailover,
				Ordinal: ordinal,
				Reason:  "a failover swapped the node with its own replica",
			}, true
		}
		return Action{
			Kind:     ActionReplicate,
			Ordinal:  ordinal,
			TargetID: r.ID,
			Reason:   "a failover moved the node's shard to its own replica; attaching it before failing over",
		}, true
	}
	return Action{}, false
}

// PlanCanonical computes the next actions that bring the ordinals 0..P(1+R)-1 back to the
// canonical layout. nodes holds the own view of every reachable ordinal.
//
// Preconditions (otherwise the plan is Blocked and has no actions): every ordinal is reachable,
// no slot migration is in progress and exactly P of the ordinals are primaries serving slots. Nodes
// that rejoined as empty primaries are handled by the plan itself, so callers must not rebalance
// the replicas between plans: phase A temporarily gives a shard one replica too many.
//
// Phase A puts a primary on every primary ordinal p:
//   - p replicates a primary on a higher ordinal: coordinated failover of p. When several
//     primary ordinals replicate the same primary, the one whose replica ordinals include it wins.
//   - p replicates a primary already on a primary ordinal, or is an empty primary: p replicates a
//     primary that no primary ordinal is taking over (preferably one of its own replica
//     ordinals). The failover follows on a later plan, once p is in sync.
//
// Phase B, only when phase A has nothing left to do, attaches every replica ordinal to its
// primary ordinal. After phase A no replica ordinal owns slots, so CLUSTER REPLICATE is safe.
func PlanCanonical(nodes map[int]Node, primaries, replicasPerPrimary int) Plan {
	total := primaries * (1 + replicasPerPrimary)
	for o := range total {
		if _, ok := nodes[o]; !ok {
			return Plan{Blocked: fmt.Sprintf("ordinal %d is not reachable", o)}
		}
	}
	if IsCanonical(nodes, primaries, replicasPerPrimary) {
		return Plan{Canonical: true}
	}

	owners := make(map[string]int, primaries) // node ID -> ordinal of the primaries serving slots
	for o := range total {
		n := nodes[o]
		if n.migrationInProgress() {
			return Plan{Blocked: fmt.Sprintf("ordinal %d has a slot migration in progress", o)}
		}
		if n.ServesSlots() {
			owners[n.ID] = o
		}
	}
	if len(owners) != primaries {
		return Plan{Blocked: fmt.Sprintf("%d of ordinals 0..%d are primaries serving slots, want %d",
			len(owners), total-1, primaries)}
	}

	if actions := planPrimaries(nodes, owners, primaries, replicasPerPrimary); len(actions) > 0 {
		return Plan{Actions: actions}
	}
	return Plan{Actions: planReplicas(nodes, primaries, replicasPerPrimary)}
}

// planPrimaries implements phase A of PlanCanonical.
func planPrimaries(nodes map[int]Node, owners map[string]int, primaries, replicasPerPrimary int) []Action {
	// claimed marks the primaries whose shard already has, or is getting, a primary ordinal.
	claimed := make(map[int]bool, primaries)
	var pending []int
	for p := range primaries {
		if nodes[p].ServesSlots() {
			claimed[p] = true
		} else {
			pending = append(pending, p)
		}
	}

	var actions []Action
	done := make(map[int]bool, len(pending))
	// First pass: primaries swapped with one of their own replicas. Second pass: the rest.
	for _, ownOnly := range []bool{true, false} {
		for _, p := range pending {
			n := nodes[p]
			if done[p] || n.Master {
				continue
			}
			o, ok := owners[n.MasterID]
			if !ok || o < primaries || claimed[o] {
				continue
			}
			if ownOnly && !slices.Contains(ReplicaOrdinals(p, primaries, replicasPerPrimary), o) {
				continue
			}
			actions = append(actions, Action{
				Kind:    ActionFailover,
				Ordinal: p,
				Reason:  fmt.Sprintf("primary ordinal %d replicates the primary at ordinal %d", p, o),
			})
			claimed[o], done[p] = true, true
		}
	}

	for _, p := range pending {
		if done[p] {
			continue
		}
		target := unclaimedOwner(owners, claimed, ReplicaOrdinals(p, primaries, replicasPerPrimary))
		if target < 0 {
			// Unreachable with exactly P owners: every pending ordinal has an unclaimed owner.
			continue
		}
		actions = append(actions, Action{
			Kind:     ActionReplicate,
			Ordinal:  p,
			TargetID: nodes[target].ID,
			Reason: fmt.Sprintf("primary ordinal %d cannot take over its shard yet; attaching it to the primary at ordinal %d",
				p, target),
		})
		claimed[target] = true
	}
	return actions
}

// unclaimedOwner returns the ordinal of a primary serving slots that no primary ordinal is taking
// over, preferring one of the preferred ordinals and then the lowest ordinal; -1 if none is left.
func unclaimedOwner(owners map[string]int, claimed map[int]bool, preferred []int) int {
	unclaimed := make([]int, 0, len(owners))
	for _, o := range owners {
		if !claimed[o] {
			unclaimed = append(unclaimed, o)
		}
	}
	for _, o := range preferred {
		if slices.Contains(unclaimed, o) {
			return o
		}
	}
	if len(unclaimed) == 0 {
		return -1
	}
	return slices.Min(unclaimed)
}

// planReplicas implements phase B of PlanCanonical.
func planReplicas(nodes map[int]Node, primaries, replicasPerPrimary int) []Action {
	var actions []Action
	for p := range primaries {
		primaryID := nodes[p].ID
		for _, j := range ReplicaOrdinals(p, primaries, replicasPerPrimary) {
			if n := nodes[j]; n.Master || n.MasterID != primaryID {
				actions = append(actions, Action{
					Kind:     ActionReplicate,
					Ordinal:  j,
					TargetID: primaryID,
					Reason:   fmt.Sprintf("replica ordinal %d does not replicate its primary ordinal %d", j, p),
				})
			}
		}
	}
	return actions
}
