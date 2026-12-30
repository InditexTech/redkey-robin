// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"strings"

	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// resetSplitRoles empties in place every node that is a primary without slots for the cluster and a replica in its
// replication (see redis.Client.ResetSplitRole), so that it can be met and given a role again: it cannot be given one
// as it is, and an upgrade that resets it never finishes (redkey-robin#256). views are those of nodes, by index. It
// returns whether a node was reset.
func (hr *HealthReconciler) resetSplitRoles(
	ctx context.Context, nodes []health.Node, views [][]redis.ClusterNode, password string,
) bool {
	reset := false
	for i, view := range views {
		self, primary := selfAndAPrimary(view)
		if self == nil || !strings.Contains(self.Flags, "master") || redis.OwnsSlots(self.Slots) {
			continue
		}
		if hr.resetSplitRole(ctx, nodes[i], *self, primary, view, password) {
			reset = true
		}
	}
	return reset
}

func (hr *HealthReconciler) resetSplitRole(
	ctx context.Context, node health.Node, self redis.ClusterNode, primary string,
	view []redis.ClusterNode, password string,
) bool {
	opCtx, cancel := context.WithTimeout(ctx, membershipPeerOpTimeout)
	defer cancel()
	client := hr.clientFactory(node.Addr, password)
	defer func() { _ = client.Close() }()
	link, err := client.ReplicationStatus(opCtx)
	if err != nil {
		hr.logger.Debug("Cannot read the replication of a primary without slots", "node", node.Name, "error", err)
		return false
	}
	if !link.Replica {
		return false
	}
	// With its link down the node may hold the only copy of the data it replicated, which is worth nothing once
	// every slot is served.
	if !link.LinkUp && !allSlotsServed(view) {
		hr.logger.Warn("Not resetting yet a node that is a primary for the cluster and still replicates",
			"node", node.Name, "nodeID", self.ID, "primaryHost", link.MasterHost, "linkUp", link.LinkUp)
		return false
	}
	if primary == "" {
		hr.logger.Warn("Cannot reset a node that is a primary for the cluster and still replicates: it knows no other primary",
			"node", node.Name, "nodeID", self.ID)
		return false
	}
	hr.logger.Warn("Resetting a node that is a primary for the cluster and still replicates",
		"node", node.Name, "nodeID", self.ID, "primaryHost", link.MasterHost, "linkUp", link.LinkUp)
	if err := client.ResetSplitRole(opCtx, primary); err != nil {
		hr.logger.Warn("Failed to reset a node with a split role", "node", node.Name, "nodeID", self.ID, "error", err)
		return false
	}
	return true
}

// selfAndAPrimary returns the entry of the node that gave view, and the ID of another primary in it.
func selfAndAPrimary(view []redis.ClusterNode) (self *redis.ClusterNode, primary string) {
	for i := range view {
		flags := view[i].Flags
		if strings.Contains(flags, "myself") {
			self = &view[i]
		} else if primary == "" && strings.Contains(flags, "master") && !isConfirmedFail(flags) &&
			!strings.Contains(flags, "noaddr") && !strings.Contains(flags, "handshake") {
			primary = view[i].ID
		}
	}
	return self, primary
}

// allSlotsServed reports whether view assigns every slot to a primary that is not failing.
func allSlotsServed(view []redis.ClusterNode) bool {
	served := 0
	for _, n := range view {
		if strings.Contains(n.Flags, "master") && !isConfirmedFail(n.Flags) {
			served += redis.CountSlotsFromRanges(n.Slots)
		}
	}
	return served == clusterTotalSlots
}
