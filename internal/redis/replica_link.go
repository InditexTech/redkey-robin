// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

// replicaRole is the role INFO replication reports for a replica.
const replicaRole = "slave"

// ReplicaLink is the replication state of a node as the node itself reports it: its own CLUSTER NODES
// entry and INFO replication. Robin uses it to tell a replica that holds a copy of its primary from
// one that does not, and to notice a replica that follows an address its primary no longer has.
type ReplicaLink struct {
	// ID is the node's cluster ID.
	ID string
	// Replica reports whether the node is a replica.
	Replica bool
	// MasterID is the ID of the primary a replica follows (empty for a primary).
	MasterID string
	// LinkUp reports whether the link to the primary is up (master_link_status:up). It is false
	// while the replica loads a full synchronization.
	LinkUp bool
	// Syncing reports whether the replica is loading a full synchronization (master_sync_in_progress:1).
	Syncing bool
	// MasterHost and MasterPort are the address the replica replicates from. In cluster mode Redis
	// sets them when the replica is attached and does not always update them when the primary's pod
	// is recreated with the same node ID and another IP, so they can point at an address nobody has.
	MasterHost string
	MasterPort int
}

// ParseReplicaLink extracts the replication fields of INFO replication output.
func ParseReplicaLink(info string) ReplicaLink {
	fields := ParseInfoAll(info)
	port, _ := strconv.Atoi(fields["master_port"])
	return ReplicaLink{
		Replica:    fields["role"] == replicaRole,
		LinkUp:     fields["master_link_status"] == "up",
		Syncing:    fields["master_sync_in_progress"] == "1",
		MasterHost: fields["master_host"],
		MasterPort: port,
	}
}

// GetReplicaLink reads the node's own role from CLUSTER NODES and its replication link from INFO
// replication.
func (c *Client) GetReplicaLink(ctx context.Context) (ReplicaLink, error) {
	nodes, err := c.GetClusterNodes(ctx)
	if err != nil {
		return ReplicaLink{}, err
	}
	var self *ClusterNode
	for i := range nodes {
		if strings.Contains(nodes[i].Flags, "myself") {
			self = &nodes[i]
			break
		}
	}
	if self == nil {
		return ReplicaLink{}, fmt.Errorf("node %s: could not find myself in CLUSTER NODES output", c.addr)
	}
	if !strings.Contains(self.Flags, "slave") {
		return ReplicaLink{ID: self.ID}, nil
	}

	info, err := c.client.Info(ctx, "replication").Result()
	if err != nil {
		return ReplicaLink{}, fmt.Errorf("INFO replication on %s: %w", c.addr, err)
	}
	link := ParseReplicaLink(info)
	link.ID = self.ID
	link.Replica = true
	if self.Primary != "-" {
		link.MasterID = self.Primary
	}
	return link, nil
}

// FollowsAddress reports whether the address the replica replicates from is host:port. An empty host
// or a zero port in the link means the information is missing and counts as a match, so a missing
// field never makes a healthy replica look stale.
func (l ReplicaLink) FollowsAddress(host string, port int) bool {
	if l.MasterHost == "" || host == "" {
		return true
	}
	if l.MasterHost != host {
		return false
	}
	return l.MasterPort == 0 || port == 0 || l.MasterPort == port
}

// NodeAddress splits the address of a CLUSTER NODES entry (ip:port@cport, possibly followed by
// ,hostname) into its host and client port. The port is 0 when it cannot be read.
func NodeAddress(addr string) (host string, port int) {
	addr, _, _ = strings.Cut(addr, "@")
	addr, _, _ = strings.Cut(addr, ",")
	host, p, ok := strings.Cut(addr, ":")
	if !ok {
		return host, 0
	}
	port, _ = strconv.Atoi(p)
	return host, port
}
