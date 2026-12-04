// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
	"time"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/layout"
	"github.com/inditextech/redkey-robin/internal/redis"
)

const (
	// layoutPromoteTimeout bounds the wait for a coordinated failover. Redis aborts a manual
	// failover that does not complete in 5s, so a longer wait only covers the election.
	layoutPromoteTimeout = 15 * time.Second
	// layoutAttachTimeout bounds the wait for a replica's link after CLUSTER REPLICATE. A full
	// sync can take longer: the next plan then finds the replica attached and does not retry it.
	layoutAttachTimeout = 10 * time.Second
)

// inspectPodOrdinal returns the own view of the Redis node running in the pod at ordinal.
func (cr *ClusterReconciler) inspectPodOrdinal(ctx context.Context, ordinal int, password string) (layout.Node, error) {
	addr, err := cr.getPodAddr(ctx, int32(ordinal))
	if err != nil {
		return layout.Node{}, err
	}
	c := redis.NewClient(addr, password)
	defer func() { _ = c.Close() }()
	return layout.ReadNode(ctx, c)
}

// applyLayoutActionOnPod applies a layout action on the pod at the action's ordinal.
func (cr *ClusterReconciler) applyLayoutActionOnPod(ctx context.Context, action layout.Action, password string) error {
	addr, err := cr.getPodAddr(ctx, int32(action.Ordinal))
	if err != nil {
		return err
	}
	c := redis.NewClient(addr, password)
	defer func() { _ = c.Close() }()
	switch action.Kind {
	case layout.ActionFailover:
		return layout.Promote(ctx, c, layoutPromoteTimeout)
	case layout.ActionReplicate:
		return layout.Attach(ctx, c, action.TargetID, layoutAttachTimeout)
	default:
		return fmt.Errorf("unknown layout action %q", action.Kind)
	}
}

// resetPodOrdinal resets the node in the pod at ordinal to a pristine empty primary with
// flushAndPersistNode, which refuses nodes that hold slots.
func (cr *ClusterReconciler) resetPodOrdinal(ctx context.Context, ordinal int, password string) error {
	addr, err := cr.getPodAddr(ctx, int32(ordinal))
	if err != nil {
		return err
	}
	return cr.flushAndPersistNode(ctx, addr, password)
}

// readOrdinalLayout returns the own view of every reachable ordinal in 0..total-1.
func (cr *ClusterReconciler) readOrdinalLayout(ctx context.Context, total int, password string) map[int]layout.Node {
	nodes := make(map[int]layout.Node, total)
	for o := range total {
		n, err := cr.inspectOrdinal(ctx, o, password)
		if err != nil {
			cr.logger.Info("Ordinal layout: cannot read node state", "ordinal", o, "error", err)
			continue
		}
		nodes[o] = n
	}
	return nodes
}

// ensureOrdinalLayout restores the canonical ordinal layout (primaries at 0..P-1, the replicas of
// primary p at P+p*R+r) that the Rolling N+1 upgrade relies on to pick the node to drain, the
// replicas to recycle and the reshard destination. A failover leaves the roles swapped and Robin
// does not swap them back in the steady state.
//
// It returns ok=true when the layout is canonical, or when there are no replicas. Otherwise it
// applies the next step of the plan (coordinated failovers or CLUSTER REPLICATE on nodes without
// slots, never a destructive action) and returns ok=false so the caller requeues and checks again.
// When the layout cannot be restored safely (unreachable node, slot migration in progress, wrong
// number of primaries serving slots) it only logs the reason and returns ok=false.
//
// It heals the membership first (forget ghosts, meet recreated pods) but does not remediate the
// replica spread: a plan step can leave a shard with one replica too many until the next step, and
// rebalancing in between could undo it.
func (cr *ClusterReconciler) ensureOrdinalLayout(ctx context.Context, config *redisv1.RedkeyConfig, password string) (bool, error) {
	primaries := int(config.Spec.Primaries)
	replicasPerPrimary := int(config.Spec.ReplicasPerPrimary)
	if primaries == 0 || replicasPerPrimary == 0 {
		return true, nil
	}
	total := primaries * (1 + replicasPerPrimary)

	plan := layout.PlanCanonical(cr.readOrdinalLayout(ctx, total, password), primaries, replicasPerPrimary)
	if plan.Canonical {
		return true, nil
	}

	if changed, err := cr.healTopology(ctx, config, true); err != nil || changed {
		return false, err
	}
	plan = layout.PlanCanonical(cr.readOrdinalLayout(ctx, total, password), primaries, replicasPerPrimary)
	if plan.Canonical {
		return true, nil
	}
	if plan.Blocked != "" {
		cr.logger.Info("Ordinal layout: roles are not in their ordinals and cannot be restored safely yet, waiting",
			"reason", plan.Blocked)
		return false, nil
	}

	for _, action := range plan.Actions {
		cr.logger.Info("Ordinal layout: restoring roles",
			"action", action.Kind, "ordinal", action.Ordinal, "targetID", action.TargetID, "reason", action.Reason)
		if err := cr.applyLayoutAction(ctx, action, password); err != nil {
			return false, fmt.Errorf("%s on ordinal %d: %w", action.Kind, action.Ordinal, err)
		}
	}
	return false, nil
}

// ownReplicaOrdinals returns the ordinals that replicate the given ordinal in the canonical
// layout: P+o*R+r for a primary ordinal o, and the extra replicas for the extra (pivot) primary.
func ownReplicaOrdinals(config *redisv1.RedkeyConfig, ordinal int) []int {
	primaries := int(config.Spec.Primaries)
	replicasPerPrimary := int(config.Spec.ReplicasPerPrimary)
	extra := primaries * (1 + replicasPerPrimary)
	switch {
	case ordinal < primaries:
		return layout.ReplicaOrdinals(ordinal, primaries, replicasPerPrimary)
	case ordinal == extra:
		ordinals := make([]int, 0, replicasPerPrimary)
		for r := range replicasPerPrimary {
			ordinals = append(ordinals, extra+1+r)
		}
		return ordinals
	default:
		return nil
	}
}

// restoreSwappedPrimaries gives each given ordinal back the shard that a failover moved to one of
// its own replica ordinals (layout.ReclaimAction): a coordinated failover, preceded by CLUSTER
// REPLICATE when the ordinal rejoined as an empty primary. The upgrade calls it for the ordinals it
// is about to act on, so a failover during the upgrade is undone before the ordinal-based steps
// run. Unreachable ordinals are skipped; the caller's own checks handle them. It returns
// changed=true when it changed a role, so the caller requeues on a fresh topology.
func (cr *ClusterReconciler) restoreSwappedPrimaries(ctx context.Context, config *redisv1.RedkeyConfig, password string, ordinals ...int) (bool, error) {
	if config.Spec.ReplicasPerPrimary == 0 {
		return false, nil
	}
	changed := false
	seen := make(map[int]bool, len(ordinals))
	for _, o := range ordinals {
		if seen[o] {
			continue
		}
		seen[o] = true
		node, err := cr.inspectOrdinal(ctx, o, password)
		if err != nil {
			continue
		}
		var own []layout.Node
		for _, r := range ownReplicaOrdinals(config, o) {
			if n, err := cr.inspectOrdinal(ctx, r, password); err == nil {
				own = append(own, n)
			}
		}
		action, ok := layout.ReclaimAction(o, node, own)
		if !ok {
			continue
		}
		cr.logger.Warn("Rolling upgrade: a failover moved the shard of an ordinal to one of its replicas, restoring it",
			"ordinal", o, "action", action.Kind, "targetID", action.TargetID)
		if err := cr.applyLayoutAction(ctx, action, password); err != nil {
			return changed, fmt.Errorf("%s on ordinal %d: %w", action.Kind, o, err)
		}
		changed = true
	}
	return changed, nil
}

// restoreReshardDestination promotes the reshard destination back when a failover handed its slots
// to the source. After a reshard Redis demotes the drained source to a replica of the destination;
// if the destination's pod is then disrupted, the source can be promoted with those slots and the
// destination rejoins as its replica (persistent clusters keep the node identity). A reshard
// towards a replica fails, while a coordinated failover of the destination leaves the source empty
// again, ready to be recycled. It returns changed=true when it promoted the destination.
func (cr *ClusterReconciler) restoreReshardDestination(ctx context.Context, password string, source, dest int) (bool, error) {
	destNode, err := cr.inspectOrdinal(ctx, dest, password)
	if err != nil || destNode.Master {
		return false, nil
	}
	sourceNode, err := cr.inspectOrdinal(ctx, source, password)
	if err != nil || destNode.MasterID != sourceNode.ID || !sourceNode.ServesSlots() {
		return false, nil
	}
	cr.logger.Warn("Rolling upgrade: reshard destination is a replica of the source after a failover, promoting it back",
		"partition", source, "destOrdinal", dest)
	action := layout.Action{Kind: layout.ActionFailover, Ordinal: dest, Reason: "destination replicates the source"}
	if err := cr.applyLayoutAction(ctx, action, password); err != nil {
		return false, fmt.Errorf("promoting destination ordinal %d back: %w", dest, err)
	}
	return true, nil
}

// slotHolders inspects the given ordinals and returns those that own slots or take part in a slot
// migration, plus those that could not be inspected.
func (cr *ClusterReconciler) slotHolders(ctx context.Context, password string, ordinals ...int) (holders, unknown []int) {
	for _, o := range ordinals {
		n, err := cr.inspectOrdinal(ctx, o, password)
		switch {
		case err != nil:
			unknown = append(unknown, o)
		case n.HoldsSlots():
			holders = append(holders, o)
		}
	}
	return holders, unknown
}
