// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
	"github.com/inditextech/redkey-robin/internal/redis"
	"github.com/inditextech/redkey-robin/internal/upgrade"
)

// handleUpgrading is the entry point for the Upgrading status. It decides between
// Fast Upgrade (delete and recreate cluster) and Rolling N+1 (shard by shard, by replication
// and coordinated failover) based on the cluster configuration.
//
// IMPORTANT: This upgrade mechanism assumes compatible images (same major version).
// For incompatible major version upgrades, the side-by-side strategy (Phase 13) must
// be used instead.
func (cr *ClusterReconciler) handleUpgrading(ctx context.Context, config *redisv1.RedkeyConfig) (reconcileSchedule, error) {
	if fastUpgradeEligible(config) {
		return cr.handleFastUpgrade(ctx, config)
	}
	return cr.handleRollingUpgrade(ctx, config)
}

// fastUpgradeEligible reports whether the cluster qualifies for a fast upgrade that
// deletes all pods and rebuilds the cluster from scratch (data loss). It applies only
// when the cluster is ephemeral, has no replicas, AND purgeKeysOnRebalance is explicitly
// set to true. Clusters with replicas always use the rolling N+1 strategy to avoid
// service disruption.
func fastUpgradeEligible(config *redisv1.RedkeyConfig) bool {
	return config.Spec.Ephemeral &&
		config.Spec.ReplicasPerPrimary == 0 &&
		config.Spec.PurgeKeysOnRebalance != nil && *config.Spec.PurgeKeysOnRebalance
}

// --- Fast Upgrade ---

// handleFastUpgrade performs a destructive upgrade by deleting all pods and rebuilding
// the cluster from scratch. This is the fastest path but causes total data loss.
//
// Substatus lifecycle:
//   - SubstatusFastUpgrading: update StatefulSet template + ConfigMap, delete all pods
//   - SubstatusEndingFastUpgrade: wait for pods to be Ready, then trigger cluster formation
func (cr *ClusterReconciler) handleFastUpgrade(ctx context.Context, config *redisv1.RedkeyConfig) (reconcileSchedule, error) {
	switch config.Status.Substatus.Status {
	case redisv1.SubstatusFastUpgrading:
		return cr.handleFastUpgradeWaitReady(ctx, config)
	case redisv1.SubstatusEndingFastUpgrade:
		return cr.handleFastUpgradeFormCluster(ctx, config)
	default:
		return cr.handleFastUpgradeStart(ctx, config)
	}
}

func (cr *ClusterReconciler) handleFastUpgradeStart(ctx context.Context, config *redisv1.RedkeyConfig) (reconcileSchedule, error) {
	cr.logger.Info("Starting fast upgrade (purgeKeysOnRebalance=true)",
		"config", config.Name,
		"image", config.Spec.Image)

	password := cr.getPassword(ctx, config)

	// Update ConfigMap with new redis.conf
	if err := kubernetes.UpdateConfigMap(ctx, cr.client, cr.clusterName, cr.namespace, config, password); err != nil {
		return reconcileAfterInterval, fmt.Errorf("updating ConfigMap for fast upgrade: %w", err)
	}

	owner, err := cr.getOwner(ctx)
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("getting owner for fast upgrade: %w", err)
	}

	// Update StatefulSet template (image, labels, annotations, override, config checksum)
	checksum := kubernetes.ComputeConfigChecksum(config.Spec.Image, config.Spec.Version, config.Spec.RedisConfig)
	if err := kubernetes.UpdateStatefulSetTemplate(ctx, cr.client, cr.clusterName, cr.namespace, config, owner, checksum); err != nil {
		return reconcileAfterInterval, fmt.Errorf("updating StatefulSet template for fast upgrade: %w", err)
	}

	// Reconcile the Service so Service override changes are applied during upgrades.
	if err := kubernetes.ReconcileService(ctx, cr.client, config, owner); err != nil {
		return reconcileAfterInterval, fmt.Errorf("reconciling Service for fast upgrade: %w", err)
	}

	// Reconcile the PodDisruptionBudget so PDB-only changes are applied during upgrades.
	if err := kubernetes.ReconcilePDB(ctx, cr.client, config, owner); err != nil {
		return reconcileAfterInterval, fmt.Errorf("reconciling PDB for fast upgrade: %w", err)
	}
	if err := kubernetes.ReconcileAvailability(ctx, cr.client, config, owner); err != nil {
		return reconcileAfterInterval, fmt.Errorf("reconciling the availability ConfigMap for fast upgrade: %w", err)
	}

	// Set partition to 0 so deleted pods are recreated with the NEW template.
	// UpdateStatefulSetTemplate sets partition=replicas to prevent automatic rolling,
	// but for fast upgrade we need all pods to get the new image immediately.
	if err := kubernetes.SetStatefulSetPartition(ctx, cr.client, cr.clusterName, cr.namespace, 0); err != nil {
		return reconcileAfterInterval, fmt.Errorf("setting partition to 0 for fast upgrade: %w", err)
	}

	// Delete all pods — StatefulSet will recreate them with the new template
	if err := kubernetes.DeleteAllPods(ctx, cr.client, cr.clusterName, cr.namespace); err != nil {
		return reconcileAfterInterval, fmt.Errorf("deleting pods for fast upgrade: %w", err)
	}

	cr.logger.Info("Fast upgrade: pods deleted, waiting for recreation with new image")
	cr.updateSubstatus(ctx, config, redisv1.SubstatusFastUpgrading)
	return reconcileAfterWaitInterval, nil
}

func (cr *ClusterReconciler) handleFastUpgradeWaitReady(ctx context.Context, config *redisv1.RedkeyConfig) (reconcileSchedule, error) {
	totalNodes := config.Spec.Primaries + (config.Spec.Primaries * config.Spec.ReplicasPerPrimary)
	up, err := kubernetes.AllPodsUp(ctx, cr.client, cr.clusterName, cr.namespace, totalNodes)
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("checking pods during fast upgrade: %w", err)
	}
	if !up {
		cr.logger.Info("Fast upgrade: waiting for pods to be up", "expected", totalNodes)
		return reconcileAfterWaitInterval, nil
	}

	cr.logger.Info("Fast upgrade: all pods up, proceeding to cluster formation")
	cr.updateSubstatus(ctx, config, redisv1.SubstatusEndingFastUpgrade)
	return reconcileImmediately, nil
}

func (cr *ClusterReconciler) handleFastUpgradeFormCluster(ctx context.Context, config *redisv1.RedkeyConfig) (reconcileSchedule, error) {
	// Reuse the Configuring handler logic — it forms the cluster from scratch.
	// First, reset the status to Configuring so the existing handler picks it up.
	cr.logger.Info("Fast upgrade: forming cluster from scratch")

	password := cr.getPassword(ctx, config)
	totalNodes := int(config.Spec.Primaries + (config.Spec.Primaries * config.Spec.ReplicasPerPrimary))

	nodes, err := cr.initNodes(ctx, config, password)
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("initializing nodes for fast upgrade cluster formation: %w", err)
	}
	defer closeNodes(nodes)
	if len(nodes) < totalNodes {
		cr.logger.Info("Fast upgrade: not all nodes available for cluster formation", "available", len(nodes), "expected", totalNodes)
		return reconcileAfterWaitInterval, nil
	}

	primaryCount := int(config.Spec.Primaries)
	primaries := nodes[:primaryCount]

	// Check whether all nodes already share a single cluster view (gossip converged).
	converged, err := cr.checkGossipConvergence(ctx, nodes)
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("checking gossip convergence during fast upgrade: %w", err)
	}

	if !converged {
		// Nodes have not formed a single cluster view yet. This is either a fresh start
		// (clean pods) or stale state left over on PVC-backed pods. If any node still
		// carries slots from a previous incarnation, hard-reset all nodes so meet starts
		// from a clean slate. We only reset while gossip is NOT converged: once the nodes
		// share a view and we have assigned slots ourselves, resetting on every retry
		// would change node IDs and loop forever.
		needsReset := false
		for _, node := range nodes {
			info, err := node.Client().GetClusterInfo(ctx)
			if err != nil {
				return reconcileAfterInterval, fmt.Errorf("getting cluster info for %s: %w", node.Name, err)
			}
			if info.SlotsOK > 0 || info.SlotsFail > 0 {
				needsReset = true
				break
			}
		}
		if needsReset {
			for _, node := range nodes {
				if err := node.Client().ClusterReset(ctx, true); err != nil {
					cr.logger.Warn("Failed to reset node during fast upgrade", "node", node.Name, "error", err)
				}
			}
			// Return to let nodes settle after reset before trying to meet
			return reconcileAfterWaitInterval, nil
		}

		// Meet all nodes and wait for gossip to converge on a subsequent cycle.
		if err := cr.meetNodes(ctx, nodes); err != nil {
			return reconcileAfterInterval, fmt.Errorf("meeting nodes during fast upgrade: %w", err)
		}
		cr.logger.Info("Fast upgrade: gossip not converged yet, retrying")
		return reconcileAfterWaitInterval, nil
	}

	// Assign slots to primaries idempotently — assignSlots skips any primary that already
	// owns slots, so it is safe to call on every retry until the cluster verifies as ok.
	if err := cr.assignSlots(ctx, primaries); err != nil {
		return reconcileAfterInterval, fmt.Errorf("assigning slots during fast upgrade: %w", err)
	}
	cr.logger.Info("Fast upgrade: slots assigned to primaries", "primaries", primaryCount)

	// Attach replicas if configured (idempotent — skips replicas already attached correctly).
	if config.Spec.ReplicasPerPrimary > 0 {
		replicas := nodes[primaryCount:]
		if err := cr.setReplicas(ctx, primaries, replicas, config.Spec.ReplicasPerPrimary); err != nil {
			return reconcileAfterInterval, fmt.Errorf("attaching replicas during fast upgrade: %w", err)
		}
		cr.logger.Info("Fast upgrade: replicas attached", "replicasPerPrimary", config.Spec.ReplicasPerPrimary)
	}

	// Verify the cluster has converged to a healthy state (cluster_state:ok with full
	// slot coverage) before declaring success. Immediately after CLUSTER ADDSLOTS the
	// cluster needs a brief moment to mark all slots as covered and transition to ok;
	// marking the config Applied prematurely surfaces a transient cluster_state:fail.
	clusterOK, err := cr.verifyCluster(ctx, nodes[0], nodes)
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("verifying cluster after fast upgrade: %w", err)
	}
	if !clusterOK {
		cr.logger.Info("Fast upgrade: cluster not yet converged, retrying")
		return reconcileAfterWaitInterval, nil
	}

	// Ensure the primary/replica distribution matches the spec before completing. Fast
	// upgrade rebuilds the cluster from scratch, so this normally passes immediately, but
	// the check guarantees we never declare Ready with an unexpected role distribution.
	topologyOK, err := cr.ensureReplicaTopology(ctx, config)
	if err != nil {
		cr.waitFor(ctx, slog.LevelWarn, "Fast upgrade: replica topology check failed while finishing, will retry", "error", err)
		return reconcileAfterWaitInterval, nil
	}
	if !topologyOK {
		cr.logger.Info("Fast upgrade: replica topology not yet correct, remediating before completing")
		return reconcileAfterWaitInterval, nil
	}

	// Finish: set status to Ready and mark config as Applied
	cr.logger.Info("Fast upgrade completed successfully",
		"image", config.Spec.Image,
		"primaries", config.Spec.Primaries)

	config.Status.Substatus = redisv1.RedkeySubstatus{}
	config.Status.Status = redisv1.ClusterStatusReady
	if err := cr.client.Status().Update(ctx, config); err != nil {
		return reconcileAfterInterval, fmt.Errorf("updating status to Ready after fast upgrade: %w", err)
	}
	if err := cr.setConfigPhaseApplied(ctx, config); err != nil {
		return reconcileAfterInterval, err
	}

	// Populate the data-plane health conditions now so reaching Ready reflects health immediately.
	cr.refreshHealthConditions(ctx, config, cr.getPassword(ctx, config))

	return reconcileAfterInterval, nil
}

// --- Rolling N+1 Upgrade ---

// handleRollingUpgrade orchestrates the zero-downtime Rolling N+1 upgrade. Each shard is moved to
// pods that already run the new template by replication and a coordinated failover (see package
// upgrade); no slot is migrated.
//
// Substatus lifecycle:
//   - (default): update the template (OnDelete) and scale the StatefulSet up by 1 primary + R replicas
//   - AddingExtraNode: wait for the extra pods, reset stale ones and meet them into the cluster
//   - SyncingReplicas / FailingOver / RollingUpdate / ReleasingExtraNodes: move the shards one by
//     one, driven by the step record persisted in the <cluster>-upgrade-state ConfigMap
//   - RemovingExtraNode: scale down, verify the topology and set Ready
//
// DrainingNode and MovingLastSlots are only written by Robin 0.2.x and earlier (slot-migration
// upgrade); an upgrade left in those substatus cannot be resumed by this version.
func (cr *ClusterReconciler) handleRollingUpgrade(ctx context.Context, config *redisv1.RedkeyConfig) (reconcileSchedule, error) {
	switch config.Status.Substatus.Status {
	case redisv1.SubstatusUpgradeScalingUp:
		return cr.handleUpgradeScalingUp(ctx, config)
	case upgrade.SubstatusSyncingReplicas, upgrade.SubstatusFailingOver,
		upgrade.SubstatusRollingUpdate, upgrade.SubstatusReleasingExtraNodes:
		return cr.handleUpgradeShards(ctx, config)
	case redisv1.SubstatusUpgradeScalingDown:
		return cr.handleUpgradeScalingDown(ctx, config)
	case redisv1.SubstatusUpgradeResharding, redisv1.SubstatusUpgradeEnding:
		return cr.handleLegacyUpgrade(config, "")
	default:
		return cr.handleUpgradeStart(ctx, config)
	}
}

// originalPrimaries returns the number of primaries before the +1 scale up for upgrade.
func originalPrimaries(config *redisv1.RedkeyConfig) int32 {
	return config.Spec.Primaries
}

// upgradeExtraNodes returns how many extra nodes are added during upgrade (1 primary + replicas).
func upgradeExtraNodes(config *redisv1.RedkeyConfig) int32 {
	return 1 + config.Spec.ReplicasPerPrimary
}

// handleLegacyUpgrade stops on an upgrade that this version cannot resume safely: one started by
// Robin 0.2.x or earlier, which migrates slots and keeps no step record.
func (cr *ClusterReconciler) handleLegacyUpgrade(config *redisv1.RedkeyConfig, detail string) (reconcileSchedule, error) {
	cr.logger.Error("Rolling upgrade: cannot resume an upgrade started by an older Robin (slot migration). "+
		"Restore the previous Robin image until this upgrade finishes, then update Robin again; "+
		"do not change robin.image while an upgrade is in progress",
		"config", config.Name,
		"substatus", config.Status.Substatus.Status,
		"partition", config.Status.Substatus.UpgradingPartition,
		"detail", detail)
	return reconcileAfterInterval, nil
}

// handleUpgradeStart initiates the Rolling N+1 upgrade by scaling up the StatefulSet.
func (cr *ClusterReconciler) handleUpgradeStart(ctx context.Context, config *redisv1.RedkeyConfig) (reconcileSchedule, error) {
	cr.logger.Info("Starting rolling N+1 upgrade",
		"config", config.Name,
		"image", config.Spec.Image,
		"primaries", config.Spec.Primaries,
		"replicasPerPrimary", config.Spec.ReplicasPerPrimary)

	password := cr.getPassword(ctx, config)

	// Update ConfigMap first (all new pods will get the new redis.conf)
	if err := kubernetes.UpdateConfigMap(ctx, cr.client, cr.clusterName, cr.namespace, config, password); err != nil {
		return reconcileAfterInterval, fmt.Errorf("updating ConfigMap for rolling upgrade: %w", err)
	}

	// Scale up: add extra nodes (1 primary + replicasPerPrimary replicas)
	currentTotal := config.Spec.Primaries + (config.Spec.Primaries * config.Spec.ReplicasPerPrimary)
	extra := upgradeExtraNodes(config)
	targetTotal := currentTotal + extra

	cr.logger.Info("Rolling upgrade: scaling StatefulSet for extra nodes",
		"currentTotal", currentTotal, "targetTotal", targetTotal, "extraNodes", extra)

	owner, err := cr.getOwner(ctx)
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("getting owner for rolling upgrade: %w", err)
	}

	// Update the StatefulSet template BEFORE scaling up so the new pods get the new image.
	// OnDelete strategy: existing pods are NOT restarted automatically — only manually
	// deleted pods will be recreated with the new template.
	checksum := kubernetes.ComputeConfigChecksum(config.Spec.Image, config.Spec.Version, config.Spec.RedisConfig)
	if err := kubernetes.UpdateStatefulSetTemplate(ctx, cr.client, cr.clusterName, cr.namespace, config, owner, checksum); err != nil {
		return reconcileAfterInterval, fmt.Errorf("updating StatefulSet template for rolling upgrade: %w", err)
	}

	// Reconcile the Service so Service override changes are applied during upgrades.
	if err := kubernetes.ReconcileService(ctx, cr.client, config, owner); err != nil {
		return reconcileAfterInterval, fmt.Errorf("reconciling Service for rolling upgrade: %w", err)
	}

	// Reconcile the PodDisruptionBudget so PDB-only changes are applied during upgrades.
	if err := kubernetes.ReconcilePDB(ctx, cr.client, config, owner); err != nil {
		return reconcileAfterInterval, fmt.Errorf("reconciling PDB for rolling upgrade: %w", err)
	}
	if err := kubernetes.ReconcileAvailability(ctx, cr.client, config, owner); err != nil {
		return reconcileAfterInterval, fmt.Errorf("reconciling the availability ConfigMap for rolling upgrade: %w", err)
	}

	if err := kubernetes.ScaleStatefulSet(ctx, cr.client, cr.clusterName, cr.namespace, targetTotal); err != nil {
		return reconcileAfterInterval, fmt.Errorf("scaling up for rolling upgrade: %w", err)
	}

	cr.updateSubstatus(ctx, config, redisv1.SubstatusUpgradeScalingUp)
	return reconcileAfterWaitInterval, nil
}

// handleUpgradeScalingUp waits for the extra pods to be up, then meets them into the cluster as
// empty primaries: they are the reserve that receives the first shard.
func (cr *ClusterReconciler) handleUpgradeScalingUp(ctx context.Context, config *redisv1.RedkeyConfig) (reconcileSchedule, error) {
	currentTotal := config.Spec.Primaries + (config.Spec.Primaries * config.Spec.ReplicasPerPrimary)
	extra := upgradeExtraNodes(config)
	targetTotal := currentTotal + extra

	up, err := kubernetes.AllPodsUp(ctx, cr.client, cr.clusterName, cr.namespace, targetTotal)
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("checking pods during upgrade scale up: %w", err)
	}
	if !up {
		cr.waitFor(ctx, slog.LevelInfo, "Rolling upgrade: waiting for extra pods to be up", "expected", targetTotal)
		return reconcileAfterWaitInterval, nil
	}

	cr.logger.Info("Rolling upgrade: extra pods up, meeting into cluster")

	password := cr.getPassword(ctx, config)

	// Reset any extra pod that came up with stale cluster state from a PVC retained by a previous
	// upgrade (deletePVC=false). This MUST run before healTopology below, which meets every live
	// pod missing from the cluster and would integrate a stale pod under its old identity (as a
	// replica of node 0), stalling the upgrade. See sanitizeExtraNodes.
	if reset, err := cr.sanitizeExtraNodes(ctx, config, password); err != nil {
		return reconcileAfterInterval, fmt.Errorf("sanitizing extra nodes during upgrade scale up: %w", err)
	} else if reset {
		return reconcileImmediately, nil
	}

	// Heal membership before meeting the extra nodes: reintegrate any pod recreated by a
	// concurrent disruption (forget its lingering entry, meet the replacement). meetMissing=true
	// is safe here because this phase moves no slots.
	if changed, healErr := cr.healTopology(ctx, config, true); healErr != nil {
		cr.logger.Warn("Rolling upgrade: failed to heal topology during scale up, continuing", "error", healErr)
	} else if changed {
		return reconcileImmediately, nil
	}

	nodes, err := cr.initNodesWithCount(ctx, int(targetTotal), password)
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("initializing nodes for upgrade: %w", err)
	}
	defer closeNodes(nodes)

	var extraIDs []string
	for _, n := range nodes {
		if cr.ordinalOf(n.Name) >= int(currentTotal) {
			extraIDs = append(extraIDs, n.ID)
		}
	}
	cr.recordMetExtra(config, extraIDs)
	if err := cr.meetNodes(ctx, nodes); err != nil {
		return reconcileAfterInterval, fmt.Errorf("meeting nodes during upgrade scale up: %w", err)
	}

	converged, err := cr.checkGossipConvergence(ctx, nodes)
	if err != nil || !converged {
		cr.logger.Info("Rolling upgrade: gossip not converged yet after meeting extra nodes")
		return reconcileAfterWaitInterval, nil
	}

	cr.logger.Info("Rolling upgrade: extra pods met, starting to move the shards")
	config.Status.Substatus.UpgradingPartition = int(config.Spec.Primaries) - 1
	cr.updateSubstatus(ctx, config, upgrade.SubstatusSyncingReplicas)
	return reconcileImmediately, nil
}

// upgradeBlockEscalation is how long the rolling upgrade has to stay blocked before the block is logged as an error.
// The planner refuses to act on a state that it cannot account for, and the state that a failover leaves for a moment
// (the shard that a pod belonged to is now served by another) is one of them, which the next snapshot resolves: a
// failover completes in about 15 to 20 s with the default cluster-node-timeout. An error is for what someone has to
// look at (redkey-robin#204).
const upgradeBlockEscalation = time.Minute

// noteUpgradeBlock logs the reason the rolling upgrade is blocked for, or notes that it is not (reason is empty). A
// block is logged as a warning when it begins and, once, as an error when it has lasted upgradeBlockEscalation, and not
// in every cycle while it lasts. The time is counted from the cycle in which the upgrade became blocked, so a reason
// that changes while it stays blocked does not start it again, and it is logged again at the level that it has reached.
func (cr *ClusterReconciler) noteUpgradeBlock(reason string) {
	if reason == "" {
		cr.upgradeBlock, cr.upgradeBlockSince, cr.upgradeBlockEscalated = "", time.Time{}, false
		return
	}
	now := time.Now
	if cr.now != nil {
		now = cr.now
	}
	if cr.upgradeBlockSince.IsZero() {
		cr.upgradeBlockSince = now()
	}
	lasted := now().Sub(cr.upgradeBlockSince)
	changed := reason != cr.upgradeBlock
	cr.upgradeBlock = reason
	switch {
	case lasted >= upgradeBlockEscalation && (changed || !cr.upgradeBlockEscalated):
		cr.upgradeBlockEscalated = true
		cr.logger.Error("Rolling upgrade: blocked, the upgrade cannot continue safely",
			"reason", reason, "blockedFor", lasted.Round(time.Second))
	case changed:
		cr.logger.Warn("Rolling upgrade: blocked, waiting to see if the next snapshot resolves it", "reason", reason)
	default:
		cr.logger.Debug("Rolling upgrade: still blocked", "reason", reason, "blockedFor", lasted.Round(time.Second))
	}
}

// handleUpgradeShards runs one step of the shard-by-shard upgrade engine.
func (cr *ClusterReconciler) handleUpgradeShards(ctx context.Context, config *redisv1.RedkeyConfig) (reconcileSchedule, error) {
	if config.Status.Substatus.Status == redisv1.SubstatusUpgradeRollingUpdate {
		// This version always records a step before entering RollingUpdate; without a record the
		// upgrade was started by an older Robin, which recycles pods after migrating their slots.
		state, err := kubernetes.GetUpgradeState(ctx, cr.client, cr.clusterName, cr.namespace)
		if err != nil {
			return reconcileAfterInterval, err
		}
		if state == "" {
			return cr.handleLegacyUpgrade(config, "RollingUpdate without an upgrade record")
		}
	}

	engine := upgrade.NewEngine(upgrade.Config{
		Primaries:          int(config.Spec.Primaries),
		ReplicasPerPrimary: int(config.Spec.ReplicasPerPrimary),
		Ephemeral:          config.Spec.Ephemeral,
		Password:           cr.getPassword(ctx, config),
		ConfigName:         config.Name,
		ConfigUID:          string(config.UID),
		Logger:             cr.logger,
	}, &upgradeEnv{cr: cr, config: config})

	res, err := engine.Step(ctx)
	cr.noteUpgradeBlock(res.Blocked)
	switch {
	case err != nil:
		cr.retryLater(ctx, "Rolling upgrade: step failed, will retry", err)
		return reconcileAfterWaitInterval, nil
	case res.Blocked != "":
		cr.waitReason = waitReason{kind: waitKindBlocked, text: res.Blocked}
		return reconcileAfterInterval, nil
	case res.Done:
		cr.logger.Info("Rolling upgrade: every shard upgraded, removing the extra pods")
		cr.updateSubstatus(ctx, config, upgrade.SubstatusRemovingExtraNode)
		return reconcileImmediately, nil
	case res.Progress:
		return reconcileImmediately, nil
	}
	cr.logger.Info("Rolling upgrade: waiting", "reason", res.Wait)
	cr.waitReason = waitReason{kind: waitKindWaiting, text: res.Wait}
	return reconcileAfterWaitInterval, nil
}

// upgradeEnv is the Kubernetes environment of the upgrade engine.
type upgradeEnv struct {
	cr     *ClusterReconciler
	config *redisv1.RedkeyConfig
}

func (e *upgradeEnv) total() int {
	return int(e.config.Spec.Primaries*(1+e.config.Spec.ReplicasPerPrimary) + upgradeExtraNodes(e.config))
}

func (e *upgradeEnv) Pods(ctx context.Context) ([]upgrade.PodInput, error) {
	cr := e.cr
	revision, observed, err := kubernetes.GetStatefulSetUpdateRevisionObserved(ctx, cr.client, cr.clusterName, cr.namespace)
	if err != nil {
		return nil, err
	}
	if !observed || revision == "" {
		return nil, fmt.Errorf("StatefulSet update revision not observed yet")
	}
	pods, err := kubernetes.ListRedisPods(ctx, cr.client, cr.clusterName, cr.namespace)
	if err != nil {
		return nil, err
	}
	out := make([]upgrade.PodInput, 0, e.total())
	for o := range e.total() {
		st, ok := pods[o]
		in := upgrade.PodInput{Ordinal: o, Exists: ok}
		if ok {
			in.Up, in.Terminating, in.OOMKilled, in.Addr = st.Up, st.Terminating, st.OOMKilled, st.Addr
			in.Current = st.Revision == revision
		}
		out = append(out, in)
	}
	return out, nil
}

func (e *upgradeEnv) DeletePod(ctx context.Context, ordinal int) error {
	return kubernetes.DeletePod(ctx, e.cr.client, fmt.Sprintf("%s-%d", e.cr.clusterName, ordinal), e.cr.namespace)
}

func (e *upgradeEnv) HealMembership(ctx context.Context) (bool, error) {
	return e.cr.healTopology(ctx, e.config, true)
}

func (e *upgradeEnv) PromoteReplicasOfDeadPrimaries(ctx context.Context) (bool, error) {
	return e.cr.promoteReplicasOfDeadPrimaries(ctx, e.config)
}

func (e *upgradeEnv) LoadRecord(ctx context.Context) (*upgrade.Record, error) {
	state, err := kubernetes.GetUpgradeState(ctx, e.cr.client, e.cr.clusterName, e.cr.namespace)
	if err != nil || state == "" {
		return nil, err
	}
	return upgrade.DecodeRecord(state)
}

func (e *upgradeEnv) SaveRecord(ctx context.Context, rec *upgrade.Record) error {
	owner, err := e.cr.getOwner(ctx)
	if err != nil {
		return fmt.Errorf("getting owner for the upgrade record: %w", err)
	}
	state, err := rec.Encode()
	if err != nil {
		return err
	}
	return kubernetes.SaveUpgradeState(ctx, e.cr.client, e.cr.clusterName, e.cr.namespace, owner, state)
}

func (e *upgradeEnv) DeleteRecord(ctx context.Context) error {
	return kubernetes.DeleteUpgradeState(ctx, e.cr.client, e.cr.clusterName, e.cr.namespace)
}

func (e *upgradeEnv) SetStatus(ctx context.Context, substatus string, partition int) {
	sub := &e.config.Status.Substatus
	if sub.Status == substatus && sub.UpgradingPartition == partition {
		return
	}
	sub.Status, sub.UpgradingPartition = substatus, partition
	if err := e.cr.client.Status().Update(ctx, e.config); err != nil {
		e.cr.logger.Warn("Failed to update upgrade substatus (non-critical)", "substatus", substatus, "error", err)
	}
}

// handleUpgradeScalingDown scales the StatefulSet back to the original size, restores
// the RollingUpdate strategy, runs a health check, and transitions to Ready.
func (cr *ClusterReconciler) handleUpgradeScalingDown(ctx context.Context, config *redisv1.RedkeyConfig) (reconcileSchedule, error) {
	originalTotal := config.Spec.Primaries + (config.Spec.Primaries * config.Spec.ReplicasPerPrimary)
	password := cr.getPassword(ctx, config)

	// The extra pods are only removed once they serve no slots. The step record guarantees it;
	// re-check right before the scale-down, which is the one step that cannot be undone.
	if owner, err := cr.extraPodOwningSlots(ctx, config, password); err != nil {
		cr.waitFor(ctx, slog.LevelWarn, "Rolling upgrade: cannot inspect the extra pods before scaling down, will retry", "error", err)
		return reconcileAfterWaitInterval, nil
	} else if owner >= 0 {
		cr.logger.Error("Rolling upgrade: extra pod still serves slots, refusing to scale down", "ordinal", owner)
		return reconcileAfterInterval, nil
	}

	cr.logger.Info("Rolling upgrade: scaling down to original size", "targetTotal", originalTotal)

	// The extra pods are not reset before they go: a reset pod is an empty primary that knows nothing, and while it
	// is an endpoint of the Service a client that refreshes its slot map from it fails a request (#154). The PVC that
	// a persistent cluster retains (deletePVC=false) keeps their identity and keys until the next operation reuses the
	// ordinal, which resets the pod before it meets it (sanitizeExtraNodes, FindStaleScaleUpNodes).

	// Restore RollingUpdate strategy with partition=0 (all pods now have the new image,
	// so no automatic recreation will occur). This returns the StatefulSet to its normal
	// operating mode after the OnDelete-based upgrade.
	if err := kubernetes.SetStatefulSetPartition(ctx, cr.client, cr.clusterName, cr.namespace, 0); err != nil {
		return reconcileAfterInterval, fmt.Errorf("restoring RollingUpdate strategy: %w", err)
	}

	if err := kubernetes.ScaleStatefulSet(ctx, cr.client, cr.clusterName, cr.namespace, originalTotal); err != nil {
		return reconcileAfterInterval, fmt.Errorf("scaling down after upgrade: %w", err)
	}

	up, err := kubernetes.AllPodsUp(ctx, cr.client, cr.clusterName, cr.namespace, originalTotal)
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("checking pods after upgrade scale down: %w", err)
	}
	if !up {
		cr.waitFor(ctx, slog.LevelInfo, "Rolling upgrade: waiting for pods after scale down", "expected", originalTotal)
		return reconcileAfterWaitInterval, nil
	}
	// Wait for the extra pods to be gone, so the membership healing below does not meet them back.
	pods, err := kubernetes.ListRedisPods(ctx, cr.client, cr.clusterName, cr.namespace)
	if err != nil {
		return reconcileAfterInterval, err
	}
	for o := range pods {
		if o >= int(originalTotal) {
			cr.waitFor(ctx, slog.LevelInfo, "Rolling upgrade: waiting for the extra pods to terminate", "ordinal", o)
			return reconcileAfterWaitInterval, nil
		}
	}

	// Heal the topology before the health check: a pod killed during this final phase is recreated
	// empty with a new IP/ID while its old entry lingers in the gossip table, and the extra pods'
	// entries must be forgotten. meetMissing=true is safe: this phase moves no slots.
	if changed, healErr := cr.healTopology(ctx, config, true); healErr != nil {
		cr.logger.Warn("Rolling upgrade: failed to heal topology before final health check, continuing", "error", healErr)
	} else if changed {
		return reconcileImmediately, nil
	}

	node0Addr, err := cr.getPodAddr(ctx, 0)
	if err != nil {
		return reconcileAfterInterval, fmt.Errorf("getting node 0 for cluster check: %w", err)
	}
	node0Client := redis.NewClient(node0Addr, password)
	defer func() { _ = node0Client.Close() }()

	// redis-cli connects to every node of the gossip table, and a connect to a node that a fault has just killed or
	// isolated waits for the kernel, minutes if the packets are dropped. The reconcile loop is single, so the check is
	// bounded like the rest of the redis-cli commands (redkey-robin#220).
	checkCtx, cancelCheck := context.WithTimeout(ctx, cr.runtimeConfig.ClusterCommandTimeout())
	checkResult, err := node0Client.ClusterCheck(checkCtx)
	cancelCheck()
	if err != nil {
		cr.waitFor(ctx, slog.LevelWarn, "Rolling upgrade: cluster check failed, will retry", "error", err)
		return reconcileAfterWaitInterval, nil
	}
	if len(checkResult.Errors) > 0 {
		cr.waitFor(ctx, slog.LevelWarn, "Rolling upgrade: cluster check reported errors, will retry",
			"errors", checkResult.Errors)
		return reconcileAfterWaitInterval, nil
	}

	// Ensure the primary/replica distribution matches the spec before completing, by role. A pod
	// recreated during the upgrade can rejoin with the wrong role; remediate and requeue until the
	// topology is correct so we never mark Ready with the wrong number of primaries or replicas.
	topologyOK, err := cr.ensureReplicaTopology(ctx, config)
	if err != nil {
		cr.waitFor(ctx, slog.LevelWarn, "Rolling upgrade: replica topology check failed while finishing, will retry", "error", err)
		return reconcileAfterWaitInterval, nil
	}
	if !topologyOK {
		cr.logger.Info("Rolling upgrade: replica topology not yet correct, remediating before completing")
		return reconcileAfterWaitInterval, nil
	}

	cr.logger.Info("Rolling N+1 upgrade completed successfully",
		"image", config.Spec.Image,
		"primaries", config.Spec.Primaries)

	config.Status.Substatus = redisv1.RedkeySubstatus{}
	config.Status.Status = redisv1.ClusterStatusReady
	if err := cr.client.Status().Update(ctx, config); err != nil {
		return reconcileAfterInterval, fmt.Errorf("updating status to Ready after rolling upgrade: %w", err)
	}
	if err := cr.setConfigPhaseApplied(ctx, config); err != nil {
		return reconcileAfterInterval, err
	}
	if err := kubernetes.DeleteUpgradeState(ctx, cr.client, cr.clusterName, cr.namespace); err != nil {
		// A leftover record belongs to this configuration only and is discarded by the next upgrade.
		cr.logger.Warn("Rolling upgrade: failed to delete the upgrade record", "error", err)
	}

	// Populate the data-plane health conditions now so reaching Ready reflects health immediately.
	cr.refreshHealthConditions(ctx, config, cr.getPassword(ctx, config))

	return reconcileAfterInterval, nil
}

// extraPodOwningSlots returns the ordinal of a live extra pod that owns slots, or -1.
func (cr *ClusterReconciler) extraPodOwningSlots(ctx context.Context, config *redisv1.RedkeyConfig, password string) (int, error) {
	originalTotal := int(config.Spec.Primaries * (1 + config.Spec.ReplicasPerPrimary))
	pods, err := kubernetes.ListRedisPods(ctx, cr.client, cr.clusterName, cr.namespace)
	if err != nil {
		return -1, err
	}
	for o, st := range pods {
		if o < originalTotal || !st.Up {
			continue
		}
		c := redis.NewClient(st.Addr, password)
		self, err := c.GetSelfState(ctx)
		_ = c.Close()
		if err != nil {
			return -1, fmt.Errorf("inspecting extra pod %d: %w", o, err)
		}
		if self.Master && self.Slots > 0 {
			return o, nil
		}
	}
	return -1, nil
}

// --- Upgrade helper methods ---

// initNodesWithCount initializes a specific number of Redis nodes (for upgrade, which
// may have more nodes than the spec's expected topology due to the extra node).
func (cr *ClusterReconciler) initNodesWithCount(ctx context.Context, count int, password string) ([]*redis.Node, error) {
	// Pods that are being deleted are left out, as in initNodes (redkey-robin#132).
	podAddrs, err := kubernetes.GetServingPodAddresses(ctx, cr.client, cr.clusterName, cr.namespace)
	if err != nil {
		return nil, fmt.Errorf("getting pod addresses: %w", err)
	}

	var nodes []*redis.Node
	for i := range count {
		name := fmt.Sprintf("%s-%d", cr.clusterName, i)
		addr, ok := podAddrs[name]
		if !ok {
			closeNodes(nodes)
			return nil, podNotServingError{name: name}
		}
		node, err := cr.initNode(ctx, name, addr, password)
		if err != nil {
			logCycleError(ctx, cr.logger.With("node", name), "Failed to initialize node during upgrade", err)
			closeNodes(nodes)
			return nil, err
		}
		nodes = append(nodes, node)
	}
	return nodes, nil
}

// getPodAddr returns the address (IP:port) of a pod at the given ordinal.
func (cr *ClusterReconciler) getPodAddr(ctx context.Context, ordinal int32) (string, error) {
	podAddrs, err := kubernetes.GetPodAddresses(ctx, cr.client, cr.clusterName, cr.namespace)
	if err != nil {
		return "", fmt.Errorf("getting pod addresses: %w", err)
	}
	name := fmt.Sprintf("%s-%d", cr.clusterName, ordinal)
	addr, ok := podAddrs[name]
	if !ok {
		return "", podNotServingError{name: name}
	}
	return addr, nil
}

// forgetNodeFromAll makes every cluster member (up to nodeCount) forget the specified node. A pod that is being deleted
// is left out, and each call is bounded: the address of a terminating pod stops answering, and a call to it waited for
// the dial timeouts of the client, 15 s or more (redkey-robin#150).
func (cr *ClusterReconciler) forgetNodeFromAll(ctx context.Context, nodeID, password string, nodeCount int) error {
	podAddrs, err := kubernetes.GetServingPodAddresses(ctx, cr.client, cr.clusterName, cr.namespace)
	if err != nil {
		return fmt.Errorf("getting pod addresses for forget: %w", err)
	}

	for i := range nodeCount {
		name := fmt.Sprintf("%s-%d", cr.clusterName, i)
		addr, ok := podAddrs[name]
		if !ok {
			continue
		}
		c := redis.NewClient(addr, password)
		opCtx, cancel := context.WithTimeout(ctx, membershipPeerOpTimeout)
		myID, _ := c.ClusterMyID(opCtx)
		if myID == nodeID {
			cancel()
			_ = c.Close()
			continue
		}
		// A member that already forgot the node is not a failure.
		if err := c.ClusterForget(opCtx, nodeID); err != nil && !redis.IsUnknownNode(err) {
			cancel()
			_ = c.Close()
			return fmt.Errorf("node %s forgetting %s: %w", name, nodeID, err)
		}
		cancel()
		_ = c.Close()
	}
	return nil
}

// isConfirmedFail checks whether the node flags indicate a confirmed failure ("fail")
// as opposed to a suspected failure ("fail?" / pfail). Only confirmed failures should
// be forgotten — pfail is transient and may resolve via gossip.
func isConfirmedFail(flags string) bool {
	for _, flag := range strings.Split(flags, ",") {
		if flag == "fail" {
			return true
		}
	}
	return false
}
