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

// SelfState is a node's own view of its role, the slots it owns, its dataset and, for a replica,
// its replication link. The Rolling N+1 upgrade inspects every pod with it to identify each shard's
// primary and replicas from the live topology instead of the StatefulSet ordinals.
type SelfState struct {
	// ID is the node's cluster ID.
	ID string
	// Master reports whether the node is a primary.
	Master bool
	// MasterID is the ID of the primary a replica follows (empty for a primary).
	MasterID string
	// Slots is the number of slots the node owns, ignoring migrating/importing markers.
	Slots int
	// Keys is the number of keys held by the node (DBSIZE).
	Keys int64
	// LinkUp reports whether a replica's link to its primary is up (master_link_status:up).
	LinkUp bool
	// Syncing reports whether a replica is still loading the full synchronization from its primary
	// (master_sync_in_progress:1).
	Syncing bool
	// Persisting reports whether the node, with the AOF enabled, may not have its dataset in its AOF: a rewrite is in
	// progress or scheduled, or the last one failed. After a full sync, Redis turns the AOF back on with a rewrite,
	// and until it finishes the AOF on disk holds the data from before the sync, so a crash would bring the node back
	// with that data (redkey-robin#187). A rewrite that the AOF growth starts makes it true as well, for its duration.
	Persisting bool
	// Nodes is the node's CLUSTER NODES view, used to check whether it knows a given node.
	Nodes []ClusterNode
}

// Knows reports whether the node's cluster view contains id outside of the handshake phase.
func (s SelfState) Knows(id string) bool {
	for _, n := range s.Nodes {
		if n.ID == id && !strings.Contains(n.Flags, "handshake") && !strings.Contains(n.Flags, "noaddr") {
			return true
		}
	}
	return false
}

// GetSelfState reads the node's role and slots from its own CLUSTER NODES entry, its replication
// link from INFO replication and its key count from DBSIZE.
func (c *Client) GetSelfState(ctx context.Context) (SelfState, error) {
	var state SelfState

	nodes, err := c.GetClusterNodes(ctx)
	if err != nil {
		return state, err
	}
	found := false
	for _, n := range nodes {
		if !strings.Contains(n.Flags, "myself") {
			continue
		}
		state.ID = n.ID
		state.Master = strings.Contains(n.Flags, "master")
		if !state.Master && n.Primary != "-" {
			state.MasterID = n.Primary
		}
		state.Slots = CountSlotsFromRanges(n.Slots)
		found = true
		break
	}
	if !found {
		return state, fmt.Errorf("node %s: could not find myself in CLUSTER NODES output", c.addr)
	}
	state.Nodes = nodes

	info, err := c.client.Info(ctx, "replication", "persistence").Result()
	if err != nil {
		return state, fmt.Errorf("INFO replication persistence on %s: %w", c.addr, err)
	}
	fields := ParseInfoAll(info)
	if !state.Master {
		state.LinkUp = fields["master_link_status"] == "up"
		state.Syncing = fields["master_sync_in_progress"] == "1"
	}
	state.Persisting = aofPending(fields)

	size, err := c.client.DBSize(ctx).Result()
	if err != nil {
		return state, fmt.Errorf("DBSIZE on %s: %w", c.addr, err)
	}
	state.Keys = size
	return state, nil
}

// aofPending reports, from INFO persistence, whether the AOF is enabled and a rewrite is in progress, scheduled, or
// failed last time (see SelfState.Persisting).
func aofPending(fields map[string]string) bool {
	if fields["aof_enabled"] != "1" {
		return false
	}
	return fields["aof_rewrite_in_progress"] == "1" || fields["aof_rewrite_scheduled"] == "1" ||
		fields["aof_last_bgrewrite_status"] != "ok"
}

// ClusterFailover asks this replica to take over its primary with a coordinated manual failover
// (CLUSTER FAILOVER without options): the primary pauses its clients, the replica waits until it
// has processed the primary's whole replication stream and only then is promoted, so no
// acknowledged write is lost. The command returns as soon as the failover is scheduled; callers
// must poll the node's role to know when it completed.
func (c *Client) ClusterFailover(ctx context.Context) error {
	if err := c.client.Do(ctx, "CLUSTER", "FAILOVER").Err(); err != nil {
		return fmt.Errorf("CLUSTER FAILOVER on %s: %w", c.addr, err)
	}
	return nil
}

// ReplicaSyncedOffset returns the replication offset a replica has processed and whether it holds a
// complete copy of its primary's dataset: it is not loading a full synchronization, it has
// processed some of the stream, and it has been connected to its primary. A replica attached moments ago
// that has not finished its first full synchronization holds no usable data even though it is listed as
// a replica.
func (c *Client) ReplicaSyncedOffset(ctx context.Context) (int64, bool, error) {
	state, err := c.ReplicaState(ctx)
	if err != nil {
		return 0, false, err
	}
	return state.Offset, state.Synced, nil
}

// ReplicaState is what the INFO replication of a node says about the copy that it holds.
type ReplicaState struct {
	// Offset and Synced are what ReplicaSyncedOffset returns.
	Offset int64
	Synced bool
	// ReplIDs are the replication IDs of the data it holds (see ReplicationIDs).
	ReplIDs []string
}

// ReplicaState reads the INFO replication of the node once: the offset it has processed, whether it holds a
// complete copy of its primary's dataset and the replication IDs of the data it holds.
func (c *Client) ReplicaState(ctx context.Context) (ReplicaState, error) {
	fields, err := c.infoReplication(ctx)
	if err != nil {
		return ReplicaState{}, err
	}
	offset, synced := replicaSyncState(fields)
	return ReplicaState{Offset: offset, Synced: synced, ReplIDs: replicationIDs(fields)}, nil
}

// ReplicationIDs returns the replication IDs of the data that the node holds: master_replid, the ID of the
// stream it is on (the one of the primary it copied, or a new one after a promotion), and master_replid2, the
// previous one, which it still accepts for a partial synchronization. Two nodes that hold the data of the same
// shard share one of them, and the nodes of different shards share none. A node that copied a primary only
// moments ago keeps the IDs of the primary it had before. The current ID is the first of the list.
func (c *Client) ReplicationIDs(ctx context.Context) ([]string, error) {
	fields, err := c.infoReplication(ctx)
	if err != nil {
		return nil, err
	}
	return replicationIDs(fields), nil
}

func (c *Client) infoReplication(ctx context.Context) (map[string]string, error) {
	info, err := c.client.Info(ctx, "replication").Result()
	if err != nil {
		return nil, fmt.Errorf("INFO replication on %s: %w", c.addr, err)
	}
	return ParseInfoAll(info), nil
}

// unsetReplicationID is what master_replid2 holds while the node has no previous ID.
const unsetReplicationID = "0000000000000000000000000000000000000000"

// replicationIDs reads master_replid and master_replid2 from INFO replication fields, skipping the ones that are not set.
func replicationIDs(fields map[string]string) []string {
	var ids []string
	for _, key := range []string{"master_replid", "master_replid2"} {
		if id := fields[key]; id != "" && id != unsetReplicationID {
			ids = append(ids, id)
		}
	}
	return ids
}

// replicaSyncState reads the INFO replication fields of a node: the offset a replica has processed and whether
// it holds a complete copy of its primary's dataset.
//
// A replica that was pointed at a primary and has never been connected to it has not copied anything from it,
// but it can look synchronized: it is not loading anything (it is still connecting, or the primary died before the
// transfer started) and, if it was a primary before, it keeps its own replication offset, which is not comparable
// with the one of a real replica. Redis reports it as `master_link_down_since_seconds:-1`, which is what it
// uses itself to never elect such a replica; a replica that lost its link has the time that it has been down,
// and one that is connected has no such field (redkey-robin#200).
func replicaSyncState(fields map[string]string) (offset int64, synced bool) {
	if fields["role"] != replicaRole {
		return 0, false
	}
	offset, err := strconv.ParseInt(fields["slave_repl_offset"], 10, 64)
	if err != nil {
		return 0, false
	}
	neverConnected := fields["master_link_status"] != "up" && fields["master_link_down_since_seconds"] == "-1"
	return offset, fields["master_sync_in_progress"] != "1" && offset > 0 && !neverConnected
}
