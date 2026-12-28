// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
	"log/slog"
	"slices"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/panics"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// PrimariesWithoutSyncedReplicas returns the primaries that have fewer than replicasPerPrimary synced replicas among
// replicas. A replica counts when its link to the primary is up, it is not synchronizing and, with the AOF on, it holds
// the copy in its AOF already: the conditions that failOverToSurvivors asks of a replica it promotes.
func PrimariesWithoutSyncedReplicas(
	ctx context.Context, primaries, replicas []*redis.Node, replicasPerPrimary int,
) ([]*redis.Node, error) {
	synced := map[string]int{}
	for _, replica := range replicas {
		st, err := replica.Client().GetSelfState(ctx)
		if err != nil {
			return nil, fmt.Errorf("reading the replication state of %s: %w", replica.Name, err)
		}
		if st.Master || !st.LinkUp || st.Syncing || st.Persisting {
			continue
		}
		synced[st.MasterID]++
	}
	var short []*redis.Node
	for _, p := range primaries {
		if synced[p.ID] < replicasPerPrimary {
			short = append(short, p)
		}
	}
	return short, nil
}

// replicasOfUnknownPrimaries returns the nodes to remove that replicate a primary that is not among the nodes that
// answered: it is down, or being deleted. Such a replica may hold the only copy of the shard.
func replicasOfUnknownPrimaries(nodes, remove []*redis.Node) []*redis.Node {
	known := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		known[n.ID] = true
	}
	var out []*redis.Node
	for _, n := range remove {
		if n.IsReplica() && !known[n.PrimaryID] {
			out = append(out, n)
		}
	}
	return out
}

// releaseSyncedNodes turns the automatic failover back on in the nodes that were pointed at a primary with it off
// (ClusterReplicateGuarded) and have synced, or that are primaries now (a surplus replica that the attach handed a
// shard and the failover promoted, redkey-robin#231). A failure is not an error: the health reconciler does the same
// on every cycle. The nodes are asked in parallel and each call is bounded, so that one that does not answer does not
// hold the removal of the nodes back (redkey-robin#237).
func (cr *ClusterReconciler) releaseSyncedNodes(ctx context.Context, nodes []*redis.Node) {
	probeEach(ctx, cr.logger, panics.ReplicaFailoverRelease, nodes, func(ctx context.Context, n *redis.Node) bool {
		released, err := n.Client().ReleaseFailover(ctx)
		if err != nil {
			cr.logger.Debug("Could not turn the automatic failover back on", "node", n.Name, "error", err)
		}
		return released
	})
}

func nodeNames(nodes []*redis.Node) []string {
	names := make([]string, 0, len(nodes))
	for _, n := range nodes {
		names = append(names, n.Name)
	}
	return names
}

// protectKeptShards runs after the drain and before any pod is removed, and returns true when removing them cannot
// take a kept shard below replicasPerPrimary synced replicas (redkey-robin#224).
//
// The pods that the shrink deletes are mostly replicas, and some of them are the only replica of a kept primary. The
// replacement is a kept pod (a drained primary that stays, or a kept replica of another shard): until it is attached and
// has synced, removing the old replica leaves the primary without a copy, and an ephemeral primary that is lost then
// takes its slots with it. So the kept replicas are attached first and the removal waits for them to sync. A replica
// whose primary does not answer is not removed either: it may be the only copy, and the next cycle's healing promotes it.
//
// A kept replica that is pointed at another primary keeps the data of its old shard until it has synced, so it is
// pointed with the automatic failover off: if the new primary dies meanwhile, Redis must not elect it over the real
// replicas of the shard, which would flush their copy (redkey-robin#228). It is turned back on once the replica has synced.
func (cr *ClusterReconciler) protectKeptShards(
	ctx context.Context, config *redisv1.RedkeyConfig, nodes []*redis.Node, plan scaleDownPlan, remove []*redis.Node,
) bool {
	if err := cr.refreshRoles(ctx, nodes); err != nil {
		cr.waitFor(ctx, slog.LevelWarn, "Scale down: cannot read the roles before removing nodes, will retry", "error", err)
		return false
	}
	if orphans := replicasOfUnknownPrimaries(nodes, remove); len(orphans) > 0 {
		cr.waitFor(ctx, slog.LevelWarn, "Scale down: not removing replicas whose primary does not answer, "+
			"waiting for it to come back or for a takeover", "replicas", nodeNames(orphans))
		return false
	}

	replicasPerPrimary := int(config.Spec.ReplicasPerPrimary)
	if replicasPerPrimary == 0 || len(plan.keepPrimaries) == 0 {
		return true
	}
	cr.updateSubstatus(ctx, config, redisv1.SubstatusAttachingReplicas)
	ordered := orderReplicasForPrimaries(plan.keepPrimaries, plan.keepReplicas, replicasPerPrimary)
	if err := cr.setReplicas(ctx, plan.keepPrimaries, ordered, config.Spec.ReplicasPerPrimary); err != nil {
		cr.waitFor(ctx, slog.LevelWarn, "Scale down: failed to attach the kept replicas before removing nodes, will retry",
			"error", err)
		return false
	}
	cr.releaseSyncedNodes(ctx, append(slices.Clone(plan.keepPrimaries), plan.keepReplicas...))
	short, err := PrimariesWithoutSyncedReplicas(ctx, plan.keepPrimaries, plan.keepReplicas, replicasPerPrimary)
	if err != nil {
		cr.waitFor(ctx, slog.LevelWarn, "Scale down: cannot check the kept replicas before removing nodes, will retry",
			"error", err)
		return false
	}
	if len(short) > 0 {
		cr.waitFor(ctx, slog.LevelInfo, "Scale down: waiting for the kept replicas to sync before removing nodes",
			"primaries", nodeNames(short))
		return false
	}
	return true
}
