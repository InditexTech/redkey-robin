// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"context"

	"github.com/inditextech/redkey-robin/internal/redis"
)

// ReplicaIssue is a replica whose link to its primary is down: it holds no complete copy of the
// shard, so the shard has no redundancy however many replicas it lists.
type ReplicaIssue struct {
	// Node is the pod of the replica.
	Node Node
	// ID is the replica's cluster ID and MasterID the primary it follows.
	ID       string
	MasterID string
	// Syncing is true while the replica loads a full synchronization: the link is expected to be
	// down and nothing must be done.
	Syncing bool
	// Stale is true when the replica replicates from an address that is not the one the cluster has
	// for its primary (its pod was recreated with another IP): it will not recover by itself.
	Stale bool
}

// checkReplicaLinks asks every node for its replication state and returns the replicas whose link is
// down. ok is false when any replica is unlinked or any node cannot be asked, because a copy that
// cannot be confirmed is not redundancy. clusterNodes is a view of the cluster, used to find the
// current address of each primary.
func (c *Checker) checkReplicaLinks(
	ctx context.Context, nodes []Node, password string, clusterNodes []redis.ClusterNode,
) (ok bool, issues []ReplicaIssue) {
	ok = true
	primaryAddr := make(map[string]redis.ClusterNode, len(clusterNodes))
	for _, cn := range clusterNodes {
		primaryAddr[cn.ID] = cn
	}

	for _, node := range nodes {
		client := c.getOrCreateClient(node.Addr, password)
		probeCtx, cancel := context.WithTimeout(ctx, c.probeTimeout)
		link, err := client.GetReplicaLink(probeCtx)
		cancel()
		if err != nil {
			c.discardClient(node.Addr)
			c.logger.Debug("Replica link check failed to read the node", "addr", node.Addr, "error", err)
			ok = false
			continue
		}
		if !link.Replica || link.LinkUp {
			continue
		}

		ok = false
		issue := ReplicaIssue{Node: node, ID: link.ID, MasterID: link.MasterID, Syncing: link.Syncing}
		if primary, known := primaryAddr[link.MasterID]; known {
			host, port := redis.NodeAddress(primary.Addr)
			issue.Stale = !link.FollowsAddress(host, port)
		}
		issues = append(issues, issue)
	}
	return ok, issues
}
