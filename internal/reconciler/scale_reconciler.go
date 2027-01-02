// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
	"github.com/inditextech/redkey-robin/internal/panics"
	"github.com/inditextech/redkey-robin/internal/redis"
	"github.com/inditextech/redkey-robin/internal/upgrade"
)

// defaultRebalanceMaxAttempts bounds how many times a rebalance is retried when it
// fails with a transient migration error (TRYAGAIN and friends).
const defaultRebalanceMaxAttempts = 5

// fastScalingEligible reports whether the cluster qualifies for fast scaling, which
// recreates the cluster from scratch (losing all data) instead of migrating slots.
// It is only safe for ephemeral clusters with no replicas where the operator has
// explicitly opted in via purgeKeysOnRebalance.
func fastScalingEligible(config *redisv1.RedkeyConfig) bool {
	if !config.Spec.Ephemeral {
		return false
	}
	if config.Spec.ReplicasPerPrimary != 0 {
		return false
	}
	return config.Spec.PurgeKeysOnRebalance != nil && *config.Spec.PurgeKeysOnRebalance
}

// totalNodes returns the desired total node count for a topology.
func totalNodes(config *redisv1.RedkeyConfig) int {
	return int(config.Spec.Primaries + (config.Spec.Primaries * config.Spec.ReplicasPerPrimary))
}

// scaleUpTopology classifies the nodes seen during scale-up against the current cluster membership.
type scaleUpTopology struct {
	// reference is the node whose view of the cluster is the most complete: the membership below is
	// read from it and cluster-wide commands are issued from it. It is not necessarily ordinal 0.
	reference *redis.Node
	memberIDs map[string]struct{}
	// existingPrimaries are cluster members that are masters WITH slots assigned.
	existingPrimaries []*redis.Node
	// existingReplicas are cluster members that are replicas.
	existingReplicas []*redis.Node
	// pendingNodes are cluster members that are empty masters (met on a previous pass but
	// not yet configured) — these need to be assigned a role.
	pendingNodes []*redis.Node
	// newNodes are pods not yet in the cluster at all.
	newNodes []*redis.Node
}

// scaleUpPlan is the role assignment computed for a scale-up pass.
type scaleUpPlan struct {
	futurePrimaries []*redis.Node
	futureReplicas  []*redis.Node
	allPrimaries    []*redis.Node
	anchorNode      *redis.Node
}

// handleScalingUp grows the cluster: it adds the new primaries and replicas, rebalances
// the slots onto the new (empty) primaries, and finally attaches the replicas.
// See docs/operator-guide/scaling.md (Scale Up flow) for the detailed protocol. previous is the
// configuration the cluster was running before this scale-up, which says which pods were in it.
func (cr *ClusterReconciler) handleScalingUp(
	ctx context.Context, config, previous *redisv1.RedkeyConfig,
) (reconcileSchedule, error) {
	if fastScalingEligible(config) {
		return cr.handleFastScaling(ctx, config)
	}

	targetTotal := totalNodes(config)
	primaryCount := int(config.Spec.Primaries)
	cr.logger.Info("Starting scale-up reconciliation", "targetTotal", targetTotal, "primaries", primaryCount)

	// Phase 1: grow the StatefulSet so every new primary and replica pod exists.
	if schedule, done, err := cr.growStatefulSetForScaleUp(ctx, config, targetTotal); done {
		return schedule, err
	}

	password := cr.getPassword(ctx, config)
	nodes, err := cr.initNodes(ctx, config, password)
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("initializing nodes for scale up: %w", err)
	}
	defer closeNodes(nodes)
	if len(nodes) < targetTotal {
		cr.waitFor(ctx, slog.LevelInfo, "Not all nodes available for scale up, will retry", "available", len(nodes), "expected", targetTotal)
		return reconcileAfterWaitInterval, nil
	}

	// Reset new pods that remounted a PVC retained by an earlier scale-down (deletePVC=false) and
	// came up with a stale identity, so they are classified and met as brand-new empty nodes. Only the
	// pods added by this scale-up can be stale, and the pods that were in the cluster say who is a member.
	existing := 0
	if previous != nil {
		existing = totalNodes(previous)
	}
	if reset, err := cr.sanitizeScaleUpNodes(ctx, nodes, existing); err != nil {
		return reconcileAfterInterval, fmt.Errorf("sanitizing new nodes for scale up: %w", err)
	} else if reset {
		return reconcileImmediately, nil
	}

	topo, err := cr.classifyScaleUpNodes(ctx, nodes)
	if err != nil {
		return reconcileAfterInterval, err
	}

	if cr.waitForFormerPrimary(ctx, topo.existingPrimaries) {
		return reconcileAfterWaitInterval, nil
	}

	plan, schedule, ok := cr.planScaleUpRoles(ctx, config, topo)
	if !ok {
		return schedule, nil
	}

	// Introduce only the future primary nodes that are not yet in the cluster.
	// Pending nodes (empty masters from a previous pass) are already met.
	cr.updateSubstatus(ctx, config, redisv1.SubstatusInitializingNodes)
	if !cr.meetScaleUpPrimaries(ctx, topo, plan) {
		return reconcileAfterWaitInterval, nil
	}

	// Heal the topology before doing any slot work: forget the lingering entries of pods
	// recreated mid-operation (a recreated ephemeral pod rejoins with a new ID while its
	// old ID lingers in the gossip table, still owning slots, which makes redis-cli
	// rebalance across stale masters and never converge) and re-cover any orphaned slots.
	// meetMissing is false here: scale-up's empty-masters rebalance would otherwise hand
	// slots to a freshly met, not-yet-classified node destined to become a replica —
	// scale-up meets its own new nodes with explicit roles below.
	if changed, err := cr.healTopology(ctx, config, false); err != nil {
		cr.logger.Warn("Failed to heal topology during scale up", "error", err)
		return reconcileAfterWaitInterval, nil
	} else if changed {
		// Re-evaluate from a clean topology on the next pass.
		return reconcileImmediately, nil
	}

	// Phase 2: rebalance slots onto the new empty primaries.
	if !cr.rebalanceScaleUp(ctx, config, plan, password) {
		return reconcileAfterWaitInterval, nil
	}

	// Phase 3: attach the replicas.
	if !cr.attachScaleUpReplicas(ctx, config, nodes, topo, plan) {
		return reconcileAfterWaitInterval, nil
	}

	// Phase 4: validate.
	cr.updateSubstatus(ctx, config, redisv1.SubstatusVerifying)
	ok, err = cr.verifyCluster(ctx, topo.reference, nodes)
	if err != nil {
		cr.retryLater(ctx, "Failed to verify cluster after scale up, will retry", err)
		return reconcileAfterWaitInterval, nil
	}
	if !ok {
		cr.waitFor(ctx, slog.LevelInfo, "Cluster not yet healthy after scale up, will retry")
		return reconcileAfterWaitInterval, nil
	}

	return cr.finishScaling(ctx, config, previous, nodes, "scale up")
}

// growStatefulSetForScaleUp scales the StatefulSet to the target size and waits for every
// pod to be up. When done is true the caller must return schedule and err as is.
func (cr *ClusterReconciler) growStatefulSetForScaleUp(
	ctx context.Context, config *redisv1.RedkeyConfig, targetTotal int,
) (schedule reconcileSchedule, done bool, err error) {
	cr.updateSubstatus(ctx, config, redisv1.SubstatusWaitingForPods)
	if err := kubernetes.ScaleStatefulSet(ctx, cr.client, cr.clusterName, cr.namespace, int32(targetTotal)); err != nil {
		return reconcileAfterInterval, true, fmt.Errorf("scaling StatefulSet up: %w", err)
	}
	up, err := kubernetes.AllPodsUp(ctx, cr.client, cr.clusterName, cr.namespace, int32(targetTotal))
	if err != nil {
		return reconcileAfterInterval, true, fmt.Errorf("checking pods during scale up: %w", err)
	}
	if !up {
		cr.logger.Info("Waiting for new pods to be up before scaling up", "expected", targetTotal)
		return reconcileAfterWaitInterval, true, nil
	}
	return 0, false, nil
}

// classifyScaleUpNodes splits the nodes into existing cluster members and truly new pods
// that have not yet been introduced to the cluster. This avoids the broken ordinal-based
// split which would try to convert existing replicas into primaries.
func (cr *ClusterReconciler) classifyScaleUpNodes(ctx context.Context, nodes []*redis.Node) (scaleUpTopology, error) {
	// Discover which nodes are already part of the cluster from the most complete CLUSTER NODES view
	// among the nodes. Ordinal 0 is not a safe reference: when its pod was deleted and recreated
	// empty (an ephemeral pod) it is a cluster of one node until it is met again, and reading the
	// membership from it classifies the whole cluster as new nodes.
	ref, err := referenceView(ctx, nodes)
	if err != nil {
		return scaleUpTopology{}, fmt.Errorf("getting cluster nodes for topology discovery: %w", err)
	}
	clusterMembers := ref.members
	topo := scaleUpTopology{reference: ref.node, memberIDs: make(map[string]struct{}, len(clusterMembers))}
	for _, cm := range clusterMembers {
		if cm.ID != "" && !strings.Contains(cm.Flags, "handshake") {
			topo.memberIDs[cm.ID] = struct{}{}
		}
	}

	for _, node := range nodes {
		if _, isMember := topo.memberIDs[node.ID]; !isMember {
			topo.newNodes = append(topo.newNodes, node)
			continue
		}
		if err := node.RefreshInfo(ctx); err != nil {
			return scaleUpTopology{}, fmt.Errorf("refreshing existing node %s: %w", node.Name, err)
		}
		switch {
		case node.IsReplica():
			topo.existingReplicas = append(topo.existingReplicas, node)
		case node.Slots != "":
			// Master with slots — a real existing primary.
			topo.existingPrimaries = append(topo.existingPrimaries, node)
		default:
			// Master with no slots — met on a previous pass but not yet assigned a
			// role (could be a new primary waiting for rebalance, or a replica-to-be
			// that was met but not yet CLUSTER REPLICATE'd).
			topo.pendingNodes = append(topo.pendingNodes, node)
		}
	}
	return topo, nil
}

// planScaleUpRoles decides which available nodes become primaries and which become
// replicas. When ok is false the caller must return schedule.
func (cr *ClusterReconciler) planScaleUpRoles(
	ctx context.Context, config *redisv1.RedkeyConfig, topo scaleUpTopology,
) (plan scaleUpPlan, schedule reconcileSchedule, ok bool) {
	primaryCount := int(config.Spec.Primaries)

	// Nodes available for role assignment: pending (already met, prefer for primary role
	// since they're already in the cluster) + new (not yet met).
	availableNodes := append(append([]*redis.Node{}, topo.pendingNodes...), topo.newNodes...)

	// Determine how many new primaries we need.
	newPrimariesNeeded := max(primaryCount-len(topo.existingPrimaries), 0)
	if newPrimariesNeeded > len(availableNodes) {
		return scaleUpPlan{}, cr.handleScaleUpPrimaryShortage(ctx, config, topo, newPrimariesNeeded, len(availableNodes)), false
	}
	plan.futurePrimaries = availableNodes[:newPrimariesNeeded]
	plan.futureReplicas = availableNodes[newPrimariesNeeded:]

	// All primaries = existing + future primaries to add.
	plan.allPrimaries = append(topo.existingPrimaries, plan.futurePrimaries...)

	// anchorNode is the cluster member used to issue cluster-wide commands (cluster
	// fix, rebalance, slot-stability checks). It is normally an existing primary, but
	// after a chaos event that wipes every primary's slots (e.g. ephemeral pods that
	// restart and rejoin empty), existingPrimaries can be empty. In that case fall back
	// to the first available primary so scale-up can still drive recovery instead of
	// panicking on existingPrimaries[0].
	switch {
	case len(topo.existingPrimaries) > 0:
		plan.anchorNode = topo.existingPrimaries[0]
	case len(plan.allPrimaries) > 0:
		plan.anchorNode = plan.allPrimaries[0]
	default:
		plan.anchorNode = topo.reference
	}

	cr.logger.Info("Scale-up topology discovery",
		"existingPrimaries", len(topo.existingPrimaries),
		"existingReplicas", len(topo.existingReplicas),
		"pendingNodes", len(topo.pendingNodes),
		"futurePrimaries", len(plan.futurePrimaries),
		"futureReplicas", len(plan.futureReplicas))
	return plan, 0, true
}

// handleScaleUpPrimaryShortage is called when there are not enough pending/new nodes to
// fill the primary role and returns how the scale-up should be requeued.
func (cr *ClusterReconciler) handleScaleUpPrimaryShortage(
	ctx context.Context, config *redisv1.RedkeyConfig, topo scaleUpTopology, newPrimariesNeeded, availableNodes int,
) reconcileSchedule {
	// A chaos event (e.g. a pod deleted mid-scale) can leave the cluster carrying
	// surplus replicas — nodes attached as replicas beyond what the target topology
	// requires — instead of the empty primaries scale-up expects. Those replicas are
	// cluster members with a master, so they are excluded from availableNodes and the
	// primary requirement can never be met from pending/new pods alone: scale-up would
	// dead-end here retrying forever (observed as a 2->3 scale stuck with
	// newPrimariesNeeded=2, availableNodes=1 and one stray replica). Promote the surplus
	// replicas to empty primaries via the shared replica-topology remediation (CLUSTER
	// RESET SOFT + re-MEET), then re-enter and reclassify on the healed topology so the
	// promoted nodes count as available primaries.
	desiredReplicaTotal := int(config.Spec.Primaries) * int(config.Spec.ReplicasPerPrimary)
	if surplusReplicas := len(topo.existingReplicas) - desiredReplicaTotal; surplusReplicas > 0 {
		cr.logger.Info("Not enough available nodes but surplus replicas can be promoted, remediating replica topology",
			"newPrimariesNeeded", newPrimariesNeeded, "availableNodes", availableNodes,
			"surplusReplicas", surplusReplicas)
		if _, err := cr.ensureReplicaTopology(ctx, config); err != nil {
			cr.waitFor(ctx, slog.LevelWarn, "Failed to promote surplus replicas during scale up, will retry", "error", err)
			return reconcileAfterWaitInterval
		}
		return reconcileImmediately
	}
	cr.waitFor(ctx, slog.LevelInfo, "Not enough available nodes to satisfy primary requirement, will retry",
		"newPrimariesNeeded", newPrimariesNeeded, "availableNodes", availableNodes)
	return reconcileAfterWaitInterval
}

// meetScaleUpPrimaries meets the future primaries that are not yet cluster members and
// waits for gossip convergence. It returns false when the scale-up must be retried.
func (cr *ClusterReconciler) meetScaleUpPrimaries(ctx context.Context, topo scaleUpTopology, plan scaleUpPlan) bool {
	unmeetPrimaries := filterUnmet(plan.futurePrimaries, topo.memberIDs)
	if len(unmeetPrimaries) == 0 {
		return true
	}
	// Meet unmet primaries with all existing cluster members so gossip propagates.
	meetGroup := append(append([]*redis.Node{}, topo.existingPrimaries...), unmeetPrimaries...)
	if err := cr.meetNodes(ctx, meetGroup); err != nil {
		cr.retryLater(ctx, "Failed to meet new primary nodes during scale up, will retry", err)
		return false
	}
	converged, err := cr.checkGossipConvergence(ctx, meetGroup)
	if err != nil {
		cr.logger.Warn("Failed to check gossip convergence during scale up", "error", err)
		return false
	}
	if !converged {
		cr.waitFor(ctx, slog.LevelInfo, "Gossip not yet converged during scale up, will retry")
		return false
	}
	return true
}

// rebalanceScaleUp moves slots onto the new empty primaries (TRYAGAIN-protected) or, when
// there are none, repairs orphaned slots. It returns false when the scale-up must be retried.
func (cr *ClusterReconciler) rebalanceScaleUp(
	ctx context.Context, config *redisv1.RedkeyConfig, plan scaleUpPlan, password string,
) bool {
	// Only run if there are futurePrimaries that need slots. On re-entry (e.g. after
	// Phase 3 gossip convergence failed), all primaries already have slots and no
	// rebalance is needed — running it would distribute slots to pending replica nodes
	// that are visible as empty masters but should become replicas.
	if len(plan.futurePrimaries) == 0 {
		// No new primaries need slots, but a primary killed mid-operation (chaos) can leave slots
		// orphaned on the existing topology — the surviving masters then cover only part of the
		// keyspace. rebalanceWithRetry, which repairs open/uncovered slots, only runs when there are
		// future primaries, so repair here directly. Without this, verifyCluster fails on the missing
		// coverage every pass and the scale-up loops forever (WaitingForPods -> InitializingNodes ->
		// Verifying, never reaching Ready). nil weights: this is not a drain, so slots may be recovered
		// onto any master.
		if err := cr.recoverOpenSlots(ctx, plan.anchorNode, password); err != nil {
			cr.waitFor(ctx, slog.LevelWarn, "Failed to repair orphaned slots during scale up, will retry", "error", err)
			return false
		}
		return true
	}

	cr.updateSubstatus(ctx, config, redisv1.SubstatusRebalancing)
	cr.logger.Info("Starting rebalance to distribute slots to new primaries", "newPrimaries", len(plan.futurePrimaries))
	if err := cr.rebalanceWithRetry(ctx, config, plan.anchorNode, nil, false); err != nil {
		cr.retryLater(ctx, "Rebalance failed during scale up, will retry", err)
		return false
	}

	// Wait until no slots remain in a migrating/importing state.
	stable, err := cr.slotsStable(ctx, plan.anchorNode)
	if err != nil {
		cr.logger.Warn("Failed to check slot stability during scale up", "error", err)
		return false
	}
	if !stable {
		cr.waitFor(ctx, slog.LevelInfo, "Slots still migrating during scale up, will retry")
		return false
	}
	return true
}

// attachScaleUpReplicas introduces future replica nodes and attaches ALL replicas (existing +
// future) to their correct primaries. Adding replicas after rebalance avoids replicating empty
// or in-flux nodes, and prevents the rebalance from assigning slots to replicas. It returns
// false when the scale-up must be retried.
func (cr *ClusterReconciler) attachScaleUpReplicas(
	ctx context.Context, config *redisv1.RedkeyConfig, nodes []*redis.Node, topo scaleUpTopology, plan scaleUpPlan,
) bool {
	allReplicas := append(topo.existingReplicas, plan.futureReplicas...)
	if config.Spec.ReplicasPerPrimary == 0 || len(allReplicas) == 0 {
		return true
	}

	cr.updateSubstatus(ctx, config, redisv1.SubstatusAttachingReplicas)
	unmeetReplicas := filterUnmet(plan.futureReplicas, topo.memberIDs)
	if len(unmeetReplicas) > 0 {
		// Meet unmet replicas with the existing cluster so they join with empty state.
		meetGroup := append(append([]*redis.Node{}, plan.allPrimaries...), unmeetReplicas...)
		if err := cr.meetNodes(ctx, meetGroup); err != nil {
			cr.logger.Warn("Failed to meet new replica nodes during scale up", "error", err)
			return false
		}
		allActive := append(append([]*redis.Node{}, plan.allPrimaries...), allReplicas...)
		converged, err := cr.checkGossipConvergence(ctx, allActive)
		if err != nil {
			cr.logger.Warn("Failed to check gossip convergence for replicas", "error", err)
			return false
		}
		if !converged {
			cr.waitFor(ctx, slog.LevelInfo, "Gossip not yet converged for replica nodes, will retry")
			return false
		}
	}

	if err := cr.refreshRoles(ctx, nodes); err != nil {
		cr.logger.Warn("Failed to refresh roles before attaching replicas", "error", err)
		return false
	}
	if err := cr.setReplicas(ctx, plan.allPrimaries, allReplicas, config.Spec.ReplicasPerPrimary); err != nil {
		cr.waitFor(ctx, slog.LevelWarn, "Failed to attach replicas during scale up, will retry", "error", err)
		return false
	}
	return true
}

// scaleDownPlan splits the current nodes into the ones kept and the ones removed. The StatefulSet
// shrink deletes the highest ordinals, so only pods with an ordinal below the target total survive:
// kept shards must be served by surviving pods, and every surviving pod that does not serve a kept
// shard becomes a replica.
type scaleDownPlan struct {
	currentPrimaries []*redis.Node
	currentReplicas  []*redis.Node
	// keepPrimaries are the surviving primaries of the kept shards, and the surviving primaries without
	// slots that complete the set when too few shards can be kept; the latter receive slots in the drain.
	keepPrimaries []*redis.Node
	// drainPrimaries are the primaries of the shards that are dropped; their slots move to the
	// kept primaries. A surviving one becomes a replica afterwards.
	drainPrimaries []*redis.Node
	// keepReplicas are the surviving pods that end up as replicas of the kept primaries.
	keepReplicas []*redis.Node
	// removeReplicas are the pods the shrink deletes, other than drained primaries.
	removeReplicas []*redis.Node
	// failovers are surviving replicas to promote, with a coordinated failover, because the primary
	// of their (kept) shard sits on an ordinal the shrink deletes. They run before any drain.
	failovers []*redis.Node
	// attaches hand a kept shard that has no pod on a surviving ordinal to a surviving primary without slots, or to a
	// surviving replica that its shard does not need, by replication: the pod becomes a replica of the shard's
	// primary, and once it is synced the shard is one with a surviving replica, which a coordinated failover moves
	// onto it (redkey-robin#148 and #195). They run before any drain.
	attaches []scaleDownAttach
	// err reports a layout the scale-down cannot reach without losing a shard's data.
	err error
}

// scaleDownAttach makes node a replica of owner, the primary of a kept shard that has no pod on a surviving ordinal.
// node is a primary without slots or a replica that is surplus in its own shard.
type scaleDownAttach struct {
	node, owner *redis.Node
}

// countWithoutSlots returns how many of the nodes own no slots.
func countWithoutSlots(nodes []*redis.Node) int {
	return len(slices.DeleteFunc(slices.Clone(nodes), func(n *redis.Node) bool { return redis.OwnsSlots(n.Slots) }))
}

// scaleDownShard is a shard of planScaleDown: its primary, its replicas, how it can be kept (0: its primary survives,
// 1: a replica survives, 2: nothing survives) and its lowest ordinal.
type scaleDownShard struct {
	owner    *redis.Node
	replicas []*redis.Node
	class    int
	minOrd   int
}

// completeWithEmptySurvivors completes the kept shards of a plan with the surviving primaries without slots, when the
// shards that can be kept as they are (kept of them) are fewer than targetPrimaries. With replicas, each takes one of
// the unservable shards by replication (attaches); otherwise, or when there are more of them, it receives slots in the
// drain. With replicas, and when there are too few of them, the surviving replicas that their shards do not need
// (surplusReplicas) take the rest of the unservable shards the same way (redkey-robin#195). It records an error when
// there are still too few.
func (p *scaleDownPlan) completeWithEmptySurvivors(
	shards, unservable []*scaleDownShard, keep map[*redis.Node]bool, kept, targetPrimaries, replicasPerPrimary,
	targetTotal int, survives func(*redis.Node) bool, ordinalOf func(string) int,
) {
	first := unservable[0]
	var empty []*redis.Node
	for _, n := range p.currentPrimaries {
		if !redis.OwnsSlots(n.Slots) && survives(n) {
			empty = append(empty, n)
		}
	}
	slices.SortStableFunc(empty, func(a, b *redis.Node) int { return ordinalOf(a.Name) - ordinalOf(b.Name) })
	// A change of replicas must not move slots (redkey-robin#148): with replicas, a surviving primary without
	// slots takes a whole shard by replication and failover, as a surviving replica of it would. A cluster
	// without replicas drains instead: a replica there could take the shard over by itself while its primary
	// is cut off, and the writes that the primary acknowledged meanwhile would be lost (redkey-robin#130).
	if replicasPerPrimary > 0 {
		for len(unservable) > 0 && len(empty) > 0 && kept < targetPrimaries {
			sh, n := unservable[0], empty[0]
			unservable, empty = unservable[1:], empty[1:]
			p.attaches = append(p.attaches, scaleDownAttach{node: n, owner: sh.owner})
			p.drainPrimaries = slices.DeleteFunc(p.drainPrimaries, func(d *redis.Node) bool { return d == sh.owner })
			keep[n] = true
			kept++
		}
	}
	if replicasPerPrimary > 0 {
		for _, n := range surplusReplicas(shards, replicasPerPrimary, survives, ordinalOf) {
			if len(unservable) == 0 || kept >= targetPrimaries {
				break
			}
			sh := unservable[0]
			unservable = unservable[1:]
			p.attaches = append(p.attaches, scaleDownAttach{node: n, owner: sh.owner})
			p.drainPrimaries = slices.DeleteFunc(p.drainPrimaries, func(d *redis.Node) bool { return d == sh.owner })
			keep[n] = true
			kept++
		}
	}
	for _, n := range empty {
		if kept >= targetPrimaries {
			break
		}
		p.keepPrimaries = append(p.keepPrimaries, n)
		keep[n] = true
		kept++
	}
	if kept < targetPrimaries {
		p.err = fmt.Errorf("no pod of the shard served by %s survives the scale-down to %d pods, and there is no "+
			"surviving primary without slots, nor a surviving replica that its shard does not need, to take its slots",
			first.owner.Name, targetTotal)
	}
}

// surplusReplicas returns the surviving replicas that the shards that are kept have beyond the replicasPerPrimary that
// each ends with, the highest ordinals first. A shard whose primary is on a removed ordinal is failed over to its
// first surviving replica, so that one stays. Re-pointing a surplus replica to another shard leaves its own shard
// with the replicas that it keeps.
func surplusReplicas(
	shards []*scaleDownShard, replicasPerPrimary int, survives func(*redis.Node) bool, ordinalOf func(string) int,
) []*redis.Node {
	var out []*redis.Node
	for _, sh := range shards {
		if sh.class == 2 {
			continue
		}
		pods := slices.DeleteFunc(slices.Clone(sh.replicas), func(n *redis.Node) bool { return !survives(n) })
		size := len(pods)
		if survives(sh.owner) {
			size++
		} else if len(pods) > 0 {
			pods = pods[1:]
		}
		slices.SortStableFunc(pods, func(a, b *redis.Node) int { return ordinalOf(b.Name) - ordinalOf(a.Name) })
		if extra := size - (replicasPerPrimary + 1); extra > 0 {
			out = append(out, pods[:min(extra, len(pods))]...)
		}
	}
	slices.SortStableFunc(out, func(a, b *redis.Node) int { return ordinalOf(b.Name) - ordinalOf(a.Name) })
	return out
}

// planScaleDown classifies nodes by their current role and decides which shards survive. Decisions
// are topology-aware, not ordinal-based, to handle clusters where failovers have shuffled roles, but
// they respect which ordinals survive the shrink. Shards are kept in this order: those whose primary
// survives, then those with a surviving replica (which is promoted first), lowest ordinals first, and,
// only when that leaves too few, the surviving primaries without slots. In a cluster with replicas such a
// primary takes a shard that has no pod on a surviving ordinal by replication (attaches), so no slot moves;
// otherwise, or when there are more of them than such shards, it receives the slots of the dropped shards.
func planScaleDown(
	nodes []*redis.Node, targetPrimaries, replicasPerPrimary, targetTotal int, ordinalOf func(string) int,
) scaleDownPlan {
	var p scaleDownPlan
	survives := func(n *redis.Node) bool { return ordinalOf(n.Name) < targetTotal }

	var shards []*scaleDownShard
	byID := map[string]*scaleDownShard{}
	for _, n := range nodes {
		if n.IsPrimary() {
			p.currentPrimaries = append(p.currentPrimaries, n)
			if redis.OwnsSlots(n.Slots) {
				sh := &scaleDownShard{owner: n, minOrd: ordinalOf(n.Name)}
				shards = append(shards, sh)
				byID[n.ID] = sh
			}
		} else {
			p.currentReplicas = append(p.currentReplicas, n)
		}
	}
	for _, n := range p.currentReplicas {
		if sh, ok := byID[n.PrimaryID]; ok {
			sh.replicas = append(sh.replicas, n)
			sh.minOrd = min(sh.minOrd, ordinalOf(n.Name))
		}
	}
	for _, sh := range shards {
		switch {
		case survives(sh.owner):
			sh.class = 0
		case slices.ContainsFunc(sh.replicas, survives):
			sh.class = 1
		default:
			sh.class = 2
		}
	}
	slices.SortStableFunc(shards, func(a, b *scaleDownShard) int {
		if a.class != b.class {
			return a.class - b.class
		}
		return a.minOrd - b.minOrd
	})

	keep := map[*redis.Node]bool{}
	kept := 0
	// unservable are the shards, below the target, that have no pod on a surviving ordinal. Their slots can
	// only be kept by handing them to another pod, by replication or by moving them, so they are dropped
	// (drained) like the shards past the target unless a surviving primary without slots takes them over.
	var unservable []*scaleDownShard
	for _, sh := range shards {
		if kept >= targetPrimaries {
			p.drainPrimaries = append(p.drainPrimaries, sh.owner)
			continue
		}
		switch sh.class {
		case 0:
			p.keepPrimaries = append(p.keepPrimaries, sh.owner)
			keep[sh.owner] = true
			kept++
		case 1:
			idx := slices.IndexFunc(sh.replicas, survives)
			p.failovers = append(p.failovers, sh.replicas[idx])
			kept++
		default:
			p.drainPrimaries = append(p.drainPrimaries, sh.owner)
			unservable = append(unservable, sh)
		}
	}
	// Too few shards can be kept: the surviving primaries without slots complete the set, and the slots
	// of the dropped shards move onto them (the rebalance of the drain includes empty primaries). A
	// cluster without replicas gets here when a pod of a surviving ordinal came back empty. Only when
	// there are not enough of them either would the scale-down lose data.
	if len(unservable) > 0 && kept < targetPrimaries {
		p.completeWithEmptySurvivors(shards, unservable, keep, kept, targetPrimaries, replicasPerPrimary, targetTotal,
			survives, ordinalOf)
	}
	attached := func(n *redis.Node) bool {
		return slices.ContainsFunc(p.attaches, func(a scaleDownAttach) bool { return a.node == n })
	}
	for _, n := range nodes {
		switch {
		case attached(n):
		case keep[n] || slices.Contains(p.failovers, n) || slices.Contains(p.drainPrimaries, n) && !survives(n):
		case survives(n):
			p.keepReplicas = append(p.keepReplicas, n)
		default:
			p.removeReplicas = append(p.removeReplicas, n)
		}
	}
	return p
}

// orderReplicasForPrimaries orders replicas for setReplicas, which attaches the replica at index i
// to primary i/replicasPerPrimary: each primary keeps the replicas that already follow it, and only
// the others are reassigned, so no replica resynchronizes needlessly.
func orderReplicasForPrimaries(primaries, replicas []*redis.Node, replicasPerPrimary int) []*redis.Node {
	if replicasPerPrimary <= 0 {
		return replicas
	}
	slots := make([][]*redis.Node, len(primaries))
	used := map[*redis.Node]bool{}
	for i, p := range primaries {
		for _, r := range replicas {
			if len(slots[i]) < replicasPerPrimary && !used[r] && r.IsReplica() && r.PrimaryID == p.ID {
				slots[i] = append(slots[i], r)
				used[r] = true
			}
		}
	}
	var rest []*redis.Node
	for _, r := range replicas {
		if !used[r] {
			rest = append(rest, r)
		}
	}
	var out []*redis.Node
	for i := range primaries {
		for len(slots[i]) < replicasPerPrimary && len(rest) > 0 {
			slots[i] = append(slots[i], rest[0])
			rest = rest[1:]
		}
		out = append(out, slots[i]...)
	}
	return append(out, rest...)
}

// errReplicaNotSynced is returned by failOverToSurvivors for a replica that does not hold a durable copy of its shard
// yet: it is still synchronizing, or still writing what it received to its AOF.
var errReplicaNotSynced = errors.New("a surviving replica does not hold a complete copy yet")

// failOverToSurvivors promotes, with a coordinated CLUSTER FAILOVER, the surviving replica of every
// kept shard whose primary sits on an ordinal the shrink deletes. It returns once every promotion
// completed, or an error to retry on the next reconcile.
func (cr *ClusterReconciler) failOverToSurvivors(ctx context.Context, replicas []*redis.Node) error {
	for _, n := range replicas {
		// A replica that has not finished its sync holds no complete copy of the shard: promoting it would lose
		// data, and Redis refuses while its link is down. A replica attached by this scale-down gets here first.
		st, err := n.Client().GetSelfState(ctx)
		if err != nil {
			return err
		}
		if st.Master || !st.LinkUp || st.Syncing {
			return fmt.Errorf("%w: %s is not a synced replica", errReplicaNotSynced, n.Name)
		}
		// Nor one that is still writing that copy to its AOF: a crash would bring it back, as the primary, with the
		// data from before its sync (redkey-robin#187).
		if st.Persisting {
			return fmt.Errorf("%w: %s is writing it to its AOF", errReplicaNotSynced, n.Name)
		}
		cr.logger.Info("Scale down: promoting a surviving replica before the shrink", "replica", n.Name)
		if err := n.Client().ClusterFailover(ctx); err != nil {
			return err
		}
		deadline := time.Now().Add(15 * time.Second)
		for {
			st, err := n.Client().GetSelfState(ctx)
			if err == nil && st.Master && st.Slots > 0 {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("coordinated failover to %s did not complete", n.Name)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(250 * time.Millisecond):
			}
		}
	}
	return nil
}

// handleScalingDown shrinks the cluster: it moves every kept shard onto pods that survive the
// shrink (promoting a surviving replica when needed), drains the dropped shards, removes the pods
// the shrink deletes, and finally shrinks the StatefulSet.
// See docs/operator-guide/scaling.md (Scale Down flow) for the detailed protocol.
func (cr *ClusterReconciler) handleScalingDown(
	ctx context.Context, config, previous *redisv1.RedkeyConfig,
) (reconcileSchedule, error) {
	targetTotal := totalNodes(config)
	targetPrimaries := int(config.Spec.Primaries)
	cr.logger.Info("Starting scale-down reconciliation", "targetTotal", targetTotal, "targetPrimaries", targetPrimaries)

	password := cr.getPassword(ctx, config)
	nodes, err := cr.initAllNodes(ctx, password)
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("initializing nodes for scale down: %w", err)
	}
	defer closeNodes(nodes)
	if err := cr.refreshRoles(ctx, nodes); err != nil {
		cr.logger.Warn("Failed to refresh roles during scale down", "error", err)
		return reconcileAfterWaitInterval, nil
	}

	// Fast scaling is only safe when the cluster currently has no replicas.
	// Transitioning from replicasPerPrimary>0 to 0 must use normal scaling so that
	// existing replicas are cleanly removed without destroying the cluster data.
	if fastScalingEligible(config) && !hasReplicaNodes(nodes) {
		closeNodes(nodes)
		return cr.handleFastScaling(ctx, config)
	}

	// Heal the topology before evaluating node counts or draining: forget the lingering
	// entries of pods that were deleted (e.g. a chaos pod kill) or recreated mid-operation
	// and reintegrate their replacements. A dead pod's old entry lingers in the gossip
	// table flagged "fail" — often still owning slots and unreachable — so the drain
	// rebalance would try to connect to that dead address (timing out) and reference a
	// master redis-cli can no longer load ("No such master node"), deadlocking the
	// scale-down. Healing evicts those ghosts and re-covers orphaned slots so the drain
	// operates on a clean, reachable topology. meetMissing is true: scale-down adds no
	// pods, so every live pod is a legitimate member and reintegrating a recreated one is
	// safe.
	//
	// This must run BEFORE the currentTotal check below: when a slot-owning pod is killed
	// mid-scale-down it goes briefly unreachable, so initAllNodes reports fewer nodes than
	// targetTotal and the "nodes already removed" branch would otherwise verify a cluster
	// whose slots the dead pod orphaned — a check that can never pass, leaving the config
	// stuck InProgress (rk frozen in Configuring) forever.
	if changed, err := cr.healTopology(ctx, config, true); err != nil {
		cr.logger.Warn("Failed to heal topology during scale down", "error", err)
		return reconcileAfterWaitInterval, nil
	} else if changed {
		// Re-evaluate from a clean topology on the next pass.
		return reconcileImmediately, nil
	}

	if cr.waitForFormerPrimary(ctx, nodes) {
		return reconcileAfterWaitInterval, nil
	}

	if len(nodes) <= targetTotal {
		return cr.completeShrunkScaleDown(ctx, config, previous, nodes, targetTotal)
	}

	plan := planScaleDown(nodes, targetPrimaries, int(config.Spec.ReplicasPerPrimary), targetTotal, cr.ordinalOf)
	if plan.err != nil {
		cr.logger.Error("Scale down cannot proceed without losing data", "error", plan.err)
		return reconcileAfterInterval, nil
	}

	// Phase 0: a kept shard whose primary sits on an ordinal the shrink deletes is first handed to a
	// surviving replica with a coordinated failover, so the shrink never kills a serving primary.
	if len(plan.failovers) > 0 {
		cr.updateSubstatus(ctx, config, upgrade.SubstatusFailingOver)
		if err := cr.failOverToSurvivors(ctx, plan.failovers); errors.Is(err, errReplicaNotSynced) {
			cr.waitFor(ctx, slog.LevelInfo, "Scale down: waiting for a surviving replica", "reason", err)
			return reconcileAfterWaitInterval, nil
		} else if err != nil {
			cr.waitFor(ctx, slog.LevelWarn, "Scale down: failover to a surviving replica failed, will retry", "error", err)
			return reconcileAfterWaitInterval, nil
		}
		return reconcileImmediately, nil
	}

	// Phase 0, continued: a kept shard with no pod on a surviving ordinal is handed to a surviving primary without
	// slots by replication. Once that pod is a replica of the shard, the next pass sees a shard with a surviving
	// replica and fails it over, so the change of replicas moves no slot (redkey-robin#148).
	if len(plan.attaches) > 0 {
		cr.updateSubstatus(ctx, config, redisv1.SubstatusAttachingReplicas)
		for _, a := range plan.attaches {
			cr.logger.Info("Scale down: handing a shard with no surviving pod to a surviving primary without slots",
				"node", a.node.Name, "primary", a.owner.Name, "slots", a.owner.Slots)
			if err := a.node.Client().ClusterReplicateGuarded(ctx, a.owner.ID); err != nil {
				cr.waitFor(ctx, slog.LevelWarn, "Scale down: failed to attach a surviving primary without slots, will retry",
					"node", a.node.Name, "primary", a.owner.Name, "error", err)
				return reconcileAfterWaitInterval, nil
			}
		}
		return reconcileAfterWaitInterval, nil
	}

	// Build the keep and remove sets: only the pods the shrink deletes leave the cluster.
	keep := append(append([]*redis.Node{}, plan.keepPrimaries...), plan.keepReplicas...)
	remove := append([]*redis.Node{}, plan.removeReplicas...)
	for _, n := range plan.drainPrimaries {
		if cr.ordinalOf(n.Name) >= targetTotal {
			remove = append(remove, n)
		}
	}

	cr.logger.Info("Scale-down topology classification",
		"currentPrimaries", len(plan.currentPrimaries),
		"currentReplicas", len(plan.currentReplicas),
		"keepPrimaries", len(plan.keepPrimaries),
		"keepPrimariesWithoutSlots", countWithoutSlots(plan.keepPrimaries),
		"keepReplicas", len(plan.keepReplicas),
		"drainPrimaries", len(plan.drainPrimaries),
		"removeReplicas", len(plan.removeReplicas))

	// Phase 1: drain the primaries that are being removed.
	if !cr.drainScaleDownPrimaries(ctx, config, plan) {
		return reconcileAfterWaitInterval, nil
	}
	// The plan and the drain only see the pods that answered. A primary that the shrink removes and whose pod is being
	// deleted (a node drain, a fault) is not among them and may still own slots: forgetting the removed nodes and
	// shrinking the StatefulSet now would leave those slots on a node that never comes back (redkey-robin#144).
	if !cr.onlyKeptNodesOwnSlots(ctx, keep) {
		return reconcileAfterWaitInterval, nil
	}

	// Phase 1b: the pods that the shrink deletes may hold the only copy of a kept shard. Attach the kept replicas and wait
	// for them to sync first (redkey-robin#224).
	if !cr.protectKeptShards(ctx, config, nodes, plan, remove) {
		return reconcileAfterWaitInterval, nil
	}

	// Phase 2: remove the surplus nodes — replicas first to avoid spurious failovers,
	// then the now-empty primaries — propagating CLUSTER FORGET across the survivors.
	cr.updateSubstatus(ctx, config, redisv1.SubstatusRemovingNodes)
	cr.logger.Info("Removing surplus nodes from cluster", "count", len(remove))
	if err := cr.removeNodes(ctx, keep, remove); err != nil {
		cr.retryLater(ctx, "Failed to remove nodes during scale down, will retry", err)
		return reconcileAfterWaitInterval, nil
	}

	// Phase 3: shrink the StatefulSet now that the cluster no longer references the pods.
	cr.updateSubstatus(ctx, config, redisv1.SubstatusShrinkingStatefulSet)
	cr.logger.Info("Shrinking StatefulSet after node removal", "target", targetTotal)
	if err := kubernetes.ScaleStatefulSet(ctx, cr.client, cr.clusterName, cr.namespace, int32(targetTotal)); err != nil {
		return reconcileAfterInterval, fmt.Errorf("scaling StatefulSet down: %w", err)
	}

	// Re-attach replicas if needed (former primaries demoted to replicas).
	if config.Spec.ReplicasPerPrimary > 0 && len(plan.keepReplicas) > 0 {
		cr.updateSubstatus(ctx, config, redisv1.SubstatusAttachingReplicas)
		if err := cr.refreshRoles(ctx, keep); err != nil {
			cr.logger.Warn("Failed to refresh roles before re-attaching replicas", "error", err)
			return reconcileAfterWaitInterval, nil
		}
		ordered := orderReplicasForPrimaries(plan.keepPrimaries, plan.keepReplicas, int(config.Spec.ReplicasPerPrimary))
		if err := cr.setReplicas(ctx, plan.keepPrimaries, ordered, config.Spec.ReplicasPerPrimary); err != nil {
			cr.waitFor(ctx, slog.LevelWarn, "Failed to re-attach replicas during scale down, will retry", "error", err)
			return reconcileAfterWaitInterval, nil
		}
	}

	if len(keep) == 0 {
		return reconcileAfterWaitInterval, nil
	}
	cr.updateSubstatus(ctx, config, redisv1.SubstatusVerifying)
	ok, err := cr.verifyCluster(ctx, keep[0], keep)
	if err != nil || !ok {
		cr.waitFor(ctx, slog.LevelInfo, "Cluster not yet healthy after scale down, will retry")
		return reconcileAfterWaitInterval, nil
	}

	return cr.finishScaling(ctx, config, previous, keep, "scale down")
}

// completeShrunkScaleDown handles a scale-down in which no pod that the shrink removes answered: either they are gone
// or they are being deleted. It completes the scale-down only when every kept pod answers and the cluster no longer
// gives slots to any other node; then it makes sure the StatefulSet matches the target size and verifies the cluster.
//
// A primary that is being deleted in the middle of its drain is not among nodes, but it still owns slots and the
// StatefulSet, which still has the old size, recreates its pod. Shrinking the StatefulSet then would leave its slots on
// a node that never comes back, and on a persistent cluster without replicas, whose node is never forgotten while it
// owns slots, the cluster would stay down for them (redkey-robin#144). Waiting lets the pod come back, and the next
// cycle drains it.
func (cr *ClusterReconciler) completeShrunkScaleDown(
	ctx context.Context, config, previous *redisv1.RedkeyConfig, nodes []*redis.Node, targetTotal int,
) (reconcileSchedule, error) {
	cr.updateSubstatus(ctx, config, redisv1.SubstatusVerifying)
	kept, ok := keptNodesAfterScaleDown(nodes, targetTotal, cr.ordinalOf)
	if !ok {
		// A kept pod is down (a fault, a restart): nodes holds only the pods that answered.
		cr.waitFor(ctx, slog.LevelInfo, "A kept node is not reachable yet after scale down, will retry",
			"reachable", len(nodes), "expected", targetTotal)
		return reconcileAfterWaitInterval, nil
	}
	if !cr.onlyKeptNodesOwnSlots(ctx, kept) {
		return reconcileAfterWaitInterval, nil
	}
	if err := kubernetes.ScaleStatefulSet(ctx, cr.client, cr.clusterName, cr.namespace, int32(targetTotal)); err != nil {
		return reconcileAfterInterval, fmt.Errorf("scaling StatefulSet down: %w", err)
	}
	healthy, err := cr.verifyCluster(ctx, kept[0], kept)
	if err != nil || !healthy {
		cr.waitFor(ctx, slog.LevelInfo, "Cluster not yet healthy after scale down, will retry")
		return reconcileAfterWaitInterval, nil
	}
	return cr.finishScaling(ctx, config, previous, kept, "scale down")
}

// keptNodesAfterScaleDown returns the nodes that a scale-down keeps, those on the ordinals below targetTotal, and false
// when one of those ordinals did not answer: a kept pod is down, so the scale-down cannot be completed yet. A node on
// an ordinal that the shrink removes is never taken for a kept one, whatever its position in nodes.
func keptNodesAfterScaleDown(nodes []*redis.Node, targetTotal int, ordinalOf func(string) int) ([]*redis.Node, bool) {
	kept := make([]*redis.Node, 0, targetTotal)
	for _, n := range nodes {
		if ordinalOf(n.Name) < targetTotal {
			kept = append(kept, n)
		}
	}
	if len(kept) < targetTotal {
		return nil, false
	}
	return kept, true
}

// onlyKeptNodesOwnSlots reports whether, in the view of every kept node, every slot is owned by a kept node that is not
// failing (UnservedSlotOwners). It logs the owners that make it false, and a view that cannot be read makes it false.
func (cr *ClusterReconciler) onlyKeptNodesOwnSlots(ctx context.Context, kept []*redis.Node) bool {
	owners, err := UnservedSlotOwners(ctx, kept)
	if err != nil {
		cr.waitFor(ctx, slog.LevelWarn, "Scale down: cannot check who owns the slots, will retry", "error", err)
		return false
	}
	if len(owners) > 0 {
		cr.logUnservedSlotOwners("Scale down: a node that is not kept, or that is failing, still owns slots; "+
			"waiting for it to come back and be drained", owners)
		return false
	}
	return true
}

// drainScaleDownPrimaries moves every slot off the primaries being removed (weight 0) onto
// the surviving primaries (weight 1). It returns false when the scale-down must be retried.
func (cr *ClusterReconciler) drainScaleDownPrimaries(
	ctx context.Context, config *redisv1.RedkeyConfig, plan scaleDownPlan,
) bool {
	if len(plan.drainPrimaries) == 0 {
		return true
	}

	cr.updateSubstatus(ctx, config, redisv1.SubstatusDrainingPrimaries)
	cr.logger.Info("Draining primaries before removal", "drainCount", len(plan.drainPrimaries))
	// Every primary that is not kept gets weight 0: with --cluster-use-empty-masters an empty
	// primary left out of the weights would otherwise receive slots, although it ends up a replica.
	weights := make(map[string]int)
	drainHasSlots := false
	for _, n := range plan.currentPrimaries {
		weights[n.ID] = 0
	}
	for _, n := range plan.keepPrimaries {
		weights[n.ID] = 1
	}
	for _, n := range plan.drainPrimaries {
		if strings.TrimSpace(n.Slots) != "" {
			drainHasSlots = true
		}
	}
	if !drainHasSlots {
		return true
	}

	if err := cr.rebalanceWithRetry(ctx, config, plan.keepPrimaries[0], weights, true); err != nil {
		cr.retryLater(ctx, "Rebalance failed during scale down, will retry", err)
		return false
	}
	stable, err := cr.slotsStable(ctx, plan.keepPrimaries[0])
	if err != nil {
		cr.logger.Warn("Failed to check slot stability during scale down", "error", err)
		return false
	}
	if !stable {
		cr.waitFor(ctx, slog.LevelInfo, "Slots still migrating during scale down, will retry")
		return false
	}
	// Validate the drained primaries no longer hold slots.
	if err := cr.refreshRoles(ctx, plan.drainPrimaries); err != nil {
		cr.logger.Warn("Failed to refresh roles after drain", "error", err)
		return false
	}
	for _, n := range plan.drainPrimaries {
		if strings.TrimSpace(n.Slots) != "" {
			cr.waitFor(ctx, slog.LevelInfo, "Drained primary still holds slots, will retry", "node", n.Name)
			return false
		}
	}
	return true
}

// handleFastScaling recreates the cluster from scratch at the new topology. It is only
// used for eligible clusters (ephemeral, no replicas, purgeKeysOnRebalance) and accepts
// full data loss in exchange for a much faster operation.
func (cr *ClusterReconciler) handleFastScaling(ctx context.Context, config *redisv1.RedkeyConfig) (reconcileSchedule, error) {
	targetTotal := totalNodes(config)
	cr.logger.Info("Starting fast scaling reconciliation", "targetTotal", targetTotal)

	exists, err := kubernetes.StatefulSetExists(ctx, cr.client, cr.clusterName, cr.namespace)
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("checking StatefulSet for fast scaling: %w", err)
	}

	if exists {
		current, err := kubernetes.GetStatefulSetReplicas(ctx, cr.client, cr.clusterName, cr.namespace)
		if err != nil {
			return reconcileAfterInterval, fmt.Errorf("reading StatefulSet replicas for fast scaling: %w", err)
		}
		// The StatefulSet still reflects the old topology: delete it so Kubernetes wipes
		// the pods, then recreate it on the next pass.
		if int(current) != targetTotal {
			cr.updateSubstatus(ctx, config, redisv1.SubstatusDeletingStatefulSet)
			cr.logger.Info("Fast scaling: deleting StatefulSet to recreate at new size", "from", current, "to", targetTotal)
			if err := kubernetes.DeleteStatefulSet(ctx, cr.client, cr.clusterName, cr.namespace); err != nil {
				return reconcileAfterInterval, fmt.Errorf("deleting StatefulSet for fast scaling: %w", err)
			}
			return reconcileAfterWaitInterval, nil
		}
	} else {
		// Recreate all cluster objects (StatefulSet is built with the new replica count).
		cr.updateSubstatus(ctx, config, redisv1.SubstatusRecreatingCluster)
		owner, err := cr.getOwner(ctx)
		if err != nil {
			return reconcileAfterInterval, fmt.Errorf("getting owner for fast scaling: %w", err)
		}
		password := cr.getPassword(ctx, config)
		if err := kubernetes.EnsureClusterObjects(ctx, cr.client, config, owner, password); err != nil {
			return reconcileAfterInterval, fmt.Errorf("recreating cluster objects for fast scaling: %w", err)
		}
		cr.logger.Info("Fast scaling: StatefulSet recreated, waiting for pods")
		return reconcileAfterWaitInterval, nil
	}

	// StatefulSet is at the new size: wait for pods, then form the cluster from scratch.
	cr.updateSubstatus(ctx, config, redisv1.SubstatusWaitingForPods)
	up, err := kubernetes.AllPodsUp(ctx, cr.client, cr.clusterName, cr.namespace, int32(targetTotal))
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("checking pods during fast scaling: %w", err)
	}
	if !up {
		cr.logger.Info("Fast scaling: waiting for recreated pods to be up", "expected", targetTotal)
		return reconcileAfterWaitInterval, nil
	}

	password := cr.getPassword(ctx, config)
	nodes, err := cr.initNodes(ctx, config, password)
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("initializing nodes for fast scaling: %w", err)
	}
	defer closeNodes(nodes)
	if len(nodes) < targetTotal {
		cr.waitFor(ctx, slog.LevelInfo, "Fast scaling: not all nodes available, will retry", "available", len(nodes), "expected", targetTotal)
		return reconcileAfterWaitInterval, nil
	}

	cr.updateSubstatus(ctx, config, redisv1.SubstatusFormingCluster)
	cr.logger.Info("Fast scaling: forming new cluster from scratch", "nodes", len(nodes))
	if !cr.formCluster(ctx, config, nodes) {
		return reconcileAfterWaitInterval, nil
	}

	// Fast scaling builds the StatefulSet and the rest of the objects from this configuration, so nothing is left
	// of the changes that came with the scale.
	return cr.finishScaling(ctx, config, nil, nodes, "fast scaling")
}

// --- Scaling helpers ---

// finishScaling transitions the cluster to Ready, marks the config as applied, and
// records the final node topology in the status. previous is the configuration that the cluster was running before
// this one: when the changes between them need another operation besides the scale (the image, the resources, the
// labels or the Redis configuration, which the scale leaves alone), the cluster goes on to it with the configuration
// still in progress, instead of being marked Applied with those changes lost (redkey-robin#194). It is nil when
// nothing is left to compare.
func (cr *ClusterReconciler) finishScaling(
	ctx context.Context, config, previous *redisv1.RedkeyConfig, nodes []*redis.Node, op string,
) (reconcileSchedule, error) {
	// Before declaring the operation complete, ensure the cluster actually matches the
	// desired primary/replica distribution. A pod recreated during scaling can rejoin with
	// the wrong role (e.g. a replica comes back as an empty primary), leaving the wrong
	// number of primaries or a primary with too many/few replicas — which the slot/state
	// checks alone do not catch. Remediate and requeue until the topology is correct so we
	// never mark Ready with a distribution that does not match the spec.
	topologyOK, err := cr.ensureReplicaTopology(ctx, config)
	if err != nil {
		cr.waitFor(ctx, slog.LevelWarn, "Replica topology check failed while finishing scaling, will retry",
			"operation", op, "error", err)
		return reconcileAfterWaitInterval, nil
	}
	if !topologyOK {
		cr.logger.Info("Replica topology not yet correct, remediating before completing scaling",
			"operation", op)
		return reconcileAfterWaitInterval, nil
	}

	// The Service and the PDB follow the configuration: a change of spec.override.service or spec.pdb that came with
	// the scale is applied here, and the PDB depends on the number of primaries (redkey-robin#81).
	if err := cr.applyInPlaceChanges(ctx, config); err != nil {
		return reconcileAfterInterval, err
	}

	config.Status.Substatus.Status = ""
	if previous != nil {
		if next := remainingOperationStatus(DetectChanges(previous.Spec, config.Spec)); next != "" {
			cr.logger.Info("Scaling complete, the other changes of the configuration need an operation",
				"operation", op, "newStatus", next)
			if err := cr.updateNodeStatus(ctx, config, nodes); err != nil {
				cr.logger.Warn("Failed to update node status after scaling", "error", err)
			}
			if err := cr.updateClusterStatus(ctx, config, next); err != nil {
				return reconcileAfterInterval, err
			}
			return reconcileImmediately, nil
		}
	}

	if err := cr.updateClusterStatus(ctx, config, redisv1.ClusterStatusReady); err != nil {
		return reconcileAfterInterval, err
	}
	if err := cr.setConfigPhaseApplied(ctx, config); err != nil {
		return reconcileAfterInterval, err
	}

	// Populate the data-plane health conditions now so reaching Ready reflects health immediately,
	// rather than leaving them Unknown until the next reconcile cycle runs handleReady.
	cr.refreshHealthConditions(ctx, config, cr.getPassword(ctx, config))

	if err := cr.updateNodeStatus(ctx, config, nodes); err != nil {
		logCycleError(ctx, cr.logger, "Failed to update node status after scaling", err)
		// Non-critical, continue.
	}
	cr.logger.Info("Scaling complete, status set to Ready", "operation", op)
	return reconcileAfterInterval, nil
}

// hasReplicaNodes reports whether any node in the set has the replica role.
func hasReplicaNodes(nodes []*redis.Node) bool {
	for _, n := range nodes {
		if n.IsReplica() {
			return true
		}
	}
	return false
}

// initAllNodes initializes every pod that currently belongs to the cluster (regardless
// of the target topology) ordered by StatefulSet ordinal. Scale-down needs to talk to
// the nodes that are about to be removed, which are not part of the target topology.
// A pod that is being deleted is left out: its address is about to stop answering, and
// waiting for it took the retries of Init (about 90 s) in a scale-down in which a pod had
// been recreated (redkey-robin#132). handleScalingDown already expects fewer nodes than
// pods while one is lost, and heals the membership before it counts them.
func (cr *ClusterReconciler) initAllNodes(ctx context.Context, password string) ([]*redis.Node, error) {
	podAddrs, err := kubernetes.GetServingPodAddresses(ctx, cr.client, cr.clusterName, cr.namespace)
	if err != nil {
		return nil, fmt.Errorf("getting pod addresses: %w", err)
	}

	names := make([]string, 0, len(podAddrs))
	for name := range podAddrs {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool {
		return cr.ordinalOf(names[i]) < cr.ordinalOf(names[j])
	})

	var nodes []*redis.Node
	for _, name := range names {
		node, err := cr.initNode(ctx, name, podAddrs[name], password)
		if err != nil {
			logCycleError(ctx, cr.logger.With("node", name), "Failed to initialize node", err)
			closeNodes(nodes)
			return nil, err
		}
		nodes = append(nodes, node)
	}
	return nodes, nil
}

// filterUnmet returns the subset of nodes whose IDs are NOT in the given memberIDs set.
func filterUnmet(nodes []*redis.Node, memberIDs map[string]struct{}) []*redis.Node {
	var unmet []*redis.Node
	for _, n := range nodes {
		if _, ok := memberIDs[n.ID]; !ok {
			unmet = append(unmet, n)
		}
	}
	return unmet
}

// ordinalOf extracts the StatefulSet ordinal from a pod name (e.g. "mycluster-3" -> 3).
// Unrecognized names sort last.
func (cr *ClusterReconciler) ordinalOf(name string) int {
	idx := strings.LastIndex(name, "-")
	if idx < 0 || idx == len(name)-1 {
		return 1 << 30
	}
	ordinal, err := strconv.Atoi(name[idx+1:])
	if err != nil {
		return 1 << 30
	}
	return ordinal
}

// refreshRoles refreshes the cached role/slot metadata for every node.
func (cr *ClusterReconciler) refreshRoles(ctx context.Context, nodes []*redis.Node) error {
	for _, n := range nodes {
		if err := n.RefreshInfo(ctx); err != nil {
			return fmt.Errorf("refreshing %s: %w", n.Name, err)
		}
	}
	return nil
}

// rebalanceWithRetry runs a weighted rebalance from the given seed node, retrying with
// backoff until it succeeds or the attempts are exhausted. A nil/empty weights map
// performs an empty-masters rebalance that distributes slots evenly across all primaries.
//
// The retry decision is driven by the cluster's live topology and the context state, not
// by parsing redis-cli error text (which is brittle and could change between Redis
// versions):
//   - Before every attempt it inspects CLUSTER NODES for open (importing/migrating)
//     slots left behind by a previous, possibly interrupted, rebalance and repairs them
//     with redis-cli --cluster fix. redis-cli refuses to rebalance a cluster with open
//     slots, so this repair is what lets the operation make progress.
//   - A failure is retried as long as the parent context is still alive. The per-attempt
//     rebalance timeout cancels only an inner context, so a slow reshard is naturally
//     retryable; cancellation of the parent context (e.g. shutdown) aborts immediately.
func (cr *ClusterReconciler) rebalanceWithRetry(ctx context.Context, config *redisv1.RedkeyConfig, seed *redis.Node, weights map[string]int, meetMissing bool) error {
	backoff := cr.runtimeConfig.ClusterMeetWait()
	if backoff <= 0 {
		backoff = time.Second
	}
	password := cr.getPassword(ctx, config)

	var lastErr error
	for attempt := 1; attempt <= defaultRebalanceMaxAttempts; attempt++ {
		// Heal membership before touching redis-cli: a pod deleted since the last attempt leaves a
		// dead ghost in the gossip table that redis-cli --cluster fix/rebalance keeps hitting,
		// stalling ~2 minutes on its connect timeout. If healing changed the topology, the weights
		// map now references stale node IDs, so bail and let the caller re-classify nodes and rebuild
		// the weights from the healed topology.
		if changed, healErr := cr.healTopology(ctx, config, meetMissing); healErr != nil {
			cr.logger.Warn("Failed to heal topology before rebalance, continuing", "error", healErr)
		} else if changed {
			if lastErr != nil {
				return fmt.Errorf("topology changed while rebalancing from %s, re-evaluating from a clean state: %w", seed.Name, lastErr)
			}
			return fmt.Errorf("topology changed before rebalancing from %s, re-evaluating from a clean state", seed.Name)
		}

		// A pod deleted mid-operation can linger in the gossip table with an unreachable IP that
		// healTopology cannot yet forget (Kubernetes still reports a pod at that IP, or gossip has not
		// marked it fail). redis-cli --cluster fix/rebalance begins by connecting to every node, so it
		// would hang ~2 minutes on that dead node's TCP connect timeout. Probe reachability first and
		// bail if any master is unreachable, so the caller retries against a clean topology instead of
		// blocking.
		if !cr.mastersReachable(ctx, seed, password) {
			if lastErr != nil {
				return fmt.Errorf("rebalance from %s deferred, a cluster master is unreachable: %w", seed.Name, lastErr)
			}
			return fmt.Errorf("rebalance from %s deferred, a cluster master is unreachable", seed.Name)
		}

		// Repair any leftover open slots (detected structurally from CLUSTER NODES), then rebalance.
		if err := cr.recoverOpenSlots(ctx, seed, password); err != nil {
			cr.logger.Warn("Failed to recover open slots before rebalance, continuing", "error", err)
		}

		err := cr.runRebalanceOnce(ctx, seed, weights)
		if err == nil {
			return nil
		}
		// A slot migration that a previous Robin, or an attempt cut short by its timeout, left running is waited for
		// by the next cycle: another attempt would only be refused with `overlapping import exists`, and a cluster fix
		// would not help (redkey-robin#175).
		if errors.Is(err, redis.ErrMigrationsInProgress) {
			return fmt.Errorf("rebalance from %s waits: %w", seed.Name, err)
		}
		lastErr = err

		// Abort immediately only if the parent context was cancelled (e.g. shutdown). A
		// per-attempt rebalance timeout cancels only the inner context, so it falls
		// through to the retry path where the cluster is repaired and the rebalance re-run.
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt == defaultRebalanceMaxAttempts {
			break
		}

		cr.logger.Info("Rebalance attempt failed, will repair open slots and retry", "attempt", attempt, "error", err)

		// redis-cli --cluster rebalance rejects a cluster for several reasons beyond open slots on the
		// seed's own view — notably a leftover half-migration open on another node (whose importing/
		// migrating marker is local and invisible to the seed) and "Nodes don't agree about
		// configuration" epoch disagreements. redis-cli --cluster fix repairs all of them, and it
		// connects to every node so it sees state the seed's view hides. recoverOpenSlots' structural
		// detection cannot cover every refusal reason, so force a fix here after any failure to guarantee
		// forward progress and never loop indefinitely refusing and retrying. The fix is a no-op when the
		// cluster is already clean.
		if fixErr := cr.runClusterFix(ctx, seed, password); fixErr != nil {
			cr.logger.Warn("Post-failure cluster fix did not complete, will retry", "attempt", attempt, "error", fixErr)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
	}
	return fmt.Errorf("rebalance from %s did not converge after %d attempt(s): %w", seed.Name, defaultRebalanceMaxAttempts, lastErr)
}

// runRebalanceOnce performs a single weighted rebalance bounded by the configured
// rebalance timeout.
func (cr *ClusterReconciler) runRebalanceOnce(ctx context.Context, seed *redis.Node, weights map[string]int) error {
	rebalanceCtx := ctx
	if timeout := cr.runtimeConfig.RebalanceTimeout(); timeout > 0 {
		var cancel context.CancelFunc
		rebalanceCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	_, err := seed.Client().ClusterRebalanceWithWeights(rebalanceCtx, weights)
	return err
}

// recoverOpenSlots detects slots left in a migrating/importing state by a previously
// interrupted rebalance, or a coverage gap left behind by a primary that vanished (for
// example an ephemeral pod deleted mid-operation that rejoined empty with a new ID), and
// runs redis-cli --cluster fix to repair them. redis-cli refuses to rebalance a cluster
// with open OR uncovered slots, so this repair is what lets the operation make progress.
// It is a no-op when the cluster has no in-flight slots and full slot coverage.
//
// Open-slot (importing/migrating) markers are LOCAL to the node that holds them: they appear only in
// that node's own CLUSTER NODES line and are not propagated by gossip. The seed's view therefore
// cannot see a slot left open on another node, so detection probes every master's own view — without
// it, a leftover half-migration on a non-seed node stays invisible, the fix never runs, and redis-cli
// rebalance (which checks all nodes) refuses forever. Slot coverage, by contrast, is gossiped and so
// is read from the seed's view directly.
func (cr *ClusterReconciler) recoverOpenSlots(ctx context.Context, seed *redis.Node, password string) error {
	clusterNodes, err := seed.Client().GetClusterNodes(ctx)
	if err != nil {
		return err
	}
	covered := redis.SlotsFullyCovered(clusterNodes)
	inFlight := redis.HasInFlightSlots(clusterNodes) || cr.anyMasterHasOpenSlots(ctx, clusterNodes, password)
	if !inFlight && covered {
		return nil
	}

	cr.logger.Info("Slot problems detected before rebalance, running cluster fix",
		"node", seed.Name, "inFlightSlots", inFlight, "fullyCovered", covered)
	return cr.runClusterFix(ctx, seed, password)
}

// anyMasterHasOpenSlots reports whether any master currently holds a slot in a migrating or importing
// state, by inspecting each master's OWN CLUSTER NODES view. These in-flight markers are local to the
// node that owns them and are not propagated by gossip, so the seed's view alone cannot detect an open
// slot left behind on another node — the blind spot that lets a leftover half-migration stall the
// rebalance indefinitely. Masters are probed concurrently with a short per-node timeout; a probe error
// is treated as "no marker" because reachability is already guarded upstream by mastersReachable.
func (cr *ClusterReconciler) anyMasterHasOpenSlots(
	ctx context.Context, clusterNodes []redis.ClusterNode, password string,
) bool {
	var open bool
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, cn := range clusterNodes {
		if cn.IP == "" || !strings.Contains(cn.Flags, "master") {
			continue
		}
		wg.Add(1)
		go func(addr string) {
			defer wg.Done()
			// A panic leaves "no marker", the same as a probe that fails.
			defer panics.Recover(cr.logger, panics.SlotProbe)
			probeCtx, cancel := context.WithTimeout(ctx, rebalanceProbeTimeout)
			defer cancel()
			c := redis.NewClient(addr, password)
			defer func() { _ = c.Close() }()
			nodes, perr := c.GetClusterNodes(probeCtx)
			if perr != nil {
				return
			}
			if redis.HasInFlightSlots(nodes) {
				mu.Lock()
				open = true
				mu.Unlock()
			}
		}(fmt.Sprintf("%s:%d", cn.IP, redis.DefaultPort))
	}
	wg.Wait()
	return open
}

// clusterFixWatchdogInterval is how often the cluster-fix watchdog re-probes master reachability
// while a fix is in flight. It must stay well below clusterFixTimeout so a mid-fix pod death is
// detected and the fix aborted within a couple of probe cycles.
const clusterFixWatchdogInterval = 3 * time.Second

// runClusterFix runs redis-cli --cluster fix from the seed node, bounded by clusterFixTimeout (or
// the configured rebalance timeout when it is shorter). The fix both closes open (migrating/
// importing) slots and reassigns slots left uncovered, which is needed after forgetting a
// slot-owning stale node. Bounding it well below RebalanceTimeout means a fix that hits a pod
// deleted mid-operation fails fast on the dead node instead of stalling ~2 minutes on redis-cli's
// own connect timeout, letting the retry loop heal membership and re-evaluate.
//
// The static timeout alone is a blunt instrument: large clusters (40-50 nodes) need a generous cap
// for a legitimately slow but healthy fix, yet that same generous cap makes a mid-fix pod death stall
// for the whole duration. A reachability watchdog resolves the tension: it re-probes the masters
// while the fix runs and cancels it the instant one becomes unreachable, so a mid-fix death aborts
// within a couple of probe cycles regardless of how high the timeout is set.
func (cr *ClusterReconciler) runClusterFix(ctx context.Context, seed *redis.Node, password string) error {
	timeout := clusterFixTimeout
	if rebalance := cr.runtimeConfig.RebalanceTimeout(); rebalance > 0 && rebalance < timeout {
		timeout = rebalance
	}
	fixCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Watchdog: mastersReachable already ran before this fix, but a pod can be deleted while the fix is
	// in flight, and redis-cli would then block on that dead node's TCP connect for the full timeout.
	// Poll reachability during the fix and cancel it the moment a master drops so the retry loop heals
	// membership and re-evaluates, without shortening the timeout that healthy large clusters rely on.
	watchdogDone := make(chan struct{})
	defer close(watchdogDone)
	go func() {
		// A watchdog that panicked cannot tell any more that a master dropped: abort the fix, which the
		// retry loop heals and tries again, instead of leaving it to block on a dead node unwatched.
		defer panics.Recover(cr.logger, panics.FixWatchdog, func(any) { cancel() })
		ticker := time.NewTicker(clusterFixWatchdogInterval)
		defer ticker.Stop()
		for {
			select {
			case <-watchdogDone:
				return
			case <-fixCtx.Done():
				return
			case <-ticker.C:
				if !cr.mastersReachable(fixCtx, seed, password) {
					cr.logger.Info("Master became unreachable during cluster fix, aborting to heal and retry",
						"node", seed.Name)
					cancel()
					return
				}
			}
		}
	}()

	if _, err := seed.Client().ClusterFix(fixCtx); err != nil {
		return fmt.Errorf("cluster fix: %w", err)
	}
	return nil
}

// rebalanceProbeTimeout bounds the per-node reachability probe run before a rebalance/fix.
const rebalanceProbeTimeout = 3 * time.Second

// mastersReachable probes every master in the seed's view concurrently with a short per-node timeout
// and reports whether they all respond. redis-cli --cluster fix/rebalance starts by connecting to
// every node, so a single unreachable master (a pod deleted mid-operation whose entry still lingers
// in gossip) hangs the whole command for ~2 minutes on its TCP connect timeout. Probing first lets
// the caller skip a doomed rebalance and retry once the topology is clean and reachable.
func (cr *ClusterReconciler) mastersReachable(ctx context.Context, seed *redis.Node, password string) bool {
	clusterNodes, err := seed.Client().GetClusterNodes(ctx)
	if err != nil {
		return false
	}
	reachable := true
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, cn := range clusterNodes {
		if cn.IP == "" || !strings.Contains(cn.Flags, "master") {
			continue
		}
		wg.Add(1)
		go func(addr string) {
			defer wg.Done()
			// A panic counts as unreachable, like a probe that fails: the caller skips the rebalance and retries.
			defer panics.Recover(cr.logger, panics.MasterProbe, func(any) {
				mu.Lock()
				reachable = false
				mu.Unlock()
			})
			probeCtx, cancel := context.WithTimeout(ctx, rebalanceProbeTimeout)
			defer cancel()
			c := redis.NewClient(addr, password)
			defer func() { _ = c.Close() }()
			if _, perr := c.GetClusterInfo(probeCtx); perr != nil {
				mu.Lock()
				reachable = false
				mu.Unlock()
			}
		}(fmt.Sprintf("%s:%d", cn.IP, redis.DefaultPort))
	}
	wg.Wait()
	return reachable
}

// slotsStable reports whether no node currently has slots in a migrating or importing state.
func (cr *ClusterReconciler) slotsStable(ctx context.Context, seed *redis.Node) (bool, error) {
	clusterNodes, err := seed.Client().GetClusterNodes(ctx)
	if err != nil {
		return false, err
	}
	return !redis.HasInFlightSlots(clusterNodes), nil
}

// removeNodes removes the given nodes from the cluster. Replicas are removed before
// primaries to avoid spurious failovers, each removal is propagated to every surviving
// node via CLUSTER FORGET, and the removed node is shut down cleanly.
//
// The roles that the plan was made with may not be true by the time a node is removed: the
// primary of a replica to be removed may die, and Redis then elects that replica. Forgetting
// and shutting down a primary with slots takes them out of the cluster, so the automatic
// failover is turned off in every node to be removed before removing any of them, and each
// one is checked again right before its removal (redkey-robin#246). It stops at the first node
// that cannot be removed, and the next cycle plans again from what the cluster is then.
func (cr *ClusterReconciler) removeNodes(ctx context.Context, keep, remove []*redis.Node) error {
	ordered := make([]*redis.Node, 0, len(remove))
	for _, n := range remove {
		if n.IsReplica() {
			ordered = append(ordered, n)
		}
	}
	for _, n := range remove {
		if !n.IsReplica() {
			ordered = append(ordered, n)
		}
	}

	if err := cr.holdElections(ctx, ordered); err != nil {
		cr.releaseSyncedNodes(ctx, ordered)
		return err
	}

	for i, n := range ordered {
		if err := cr.checkRemovable(ctx, keep, n); err != nil {
			cr.releaseSyncedNodes(ctx, ordered[i:])
			return fmt.Errorf("not removing %s: %w", n.Name, err)
		}
		cr.forgetFromKept(ctx, keep, n)
		if err := n.Client().ShutdownSave(ctx); err != nil {
			cr.logger.Warn("Failed to shut down node cleanly, continuing", "node", n.Name, "error", err)
		}
		cr.logger.Info("Removed node from cluster", "node", n.Name)
	}

	// Allow gossip to propagate the removals before continuing.
	if wait := cr.runtimeConfig.ClusterMeetWait(); wait > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
	return nil
}

// holdElections turns the automatic failover off in the nodes, so that none of them can take
// a shard over by itself from then on.
func (cr *ClusterReconciler) holdElections(ctx context.Context, nodes []*redis.Node) error {
	held := probeEach(ctx, cr.logger, panics.ScaleDownFailoverHold, nodes,
		func(ctx context.Context, n *redis.Node) bool {
			err := n.Client().ConfigSet(ctx, redis.NoFailoverParam, "yes")
			if err != nil {
				cr.logger.Debug("Could not turn the automatic failover off", "node", n.Name, "error", err)
			}
			return err == nil
		})
	var failed []string
	for i, ok := range held {
		if !ok {
			failed = append(failed, nodes[i].Name)
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("cannot turn the automatic failover off in %s", strings.Join(failed, ", "))
	}
	return nil
}

// checkRemovable says why node cannot be removed now: it does not answer or owns slots, or a
// kept node does not answer or lists a slot owner that is not kept or is failing.
func (cr *ClusterReconciler) checkRemovable(ctx context.Context, keep []*redis.Node, node *redis.Node) error {
	readCtx, cancel := context.WithTimeout(ctx, membershipPeerOpTimeout)
	defer cancel()
	// The node is asked first: the kept nodes may not have heard yet that it won an election.
	view, err := node.Client().GetClusterNodes(readCtx)
	if err != nil {
		return fmt.Errorf("reading its role: %w", err)
	}
	for _, cn := range view {
		if hasAnyFlag(cn.Flags, "myself") && hasAnyFlag(cn.Flags, "master") && redis.OwnsSlots(cn.Slots) {
			return errors.New("it is a primary that owns slots now")
		}
	}
	owners, err := UnservedSlotOwners(ctx, keep)
	if err != nil {
		return err
	}
	if len(owners) > 0 {
		cr.logUnservedSlotOwners("Scale down: a node that is not kept, or that is failing, owns slots", owners)
		return errors.New("a slot owner is not kept or is failing")
	}
	return nil
}

// forgetFromKept makes every kept node forget node. They are asked in parallel and each call is
// bounded, so that one that does not answer does not stretch the removal.
func (cr *ClusterReconciler) forgetFromKept(ctx context.Context, keep []*redis.Node, node *redis.Node) {
	probeEach(ctx, cr.logger, panics.MembershipForget, keep, func(ctx context.Context, k *redis.Node) bool {
		if k.ID == node.ID {
			return true
		}
		// A node that already forgot it is not a failure, and nor is a replica of the node, which refuses to forget
		// its primary: setReplicas re-points it to a kept primary right after the removal, and the health check
		// does the same with any that is left. Log the others and continue.
		err := k.Client().ClusterForget(ctx, node.ID)
		if err != nil && !redis.IsUnknownNode(err) && !redis.IsForgetMyMaster(err) {
			cr.logger.Warn("Failed to forget node, continuing", "from", k.Name, "node", node.Name, "error", err)
			return false
		}
		return true
	})
}
