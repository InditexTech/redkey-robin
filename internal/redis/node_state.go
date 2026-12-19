// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// NodeState is a snapshot of a node's own view of its cluster identity and dataset. It is used
// to detect nodes that come up carrying a stale identity persisted in nodes.conf (e.g. a pod that
// remounts a retained PVC from a previous incarnation) before they are integrated into a cluster.
type NodeState struct {
	// ID is the node's cluster ID (CLUSTER MYID).
	ID string
	// IsReplica reports whether the node believes it is a replica.
	IsReplica bool
	// KnownNodes is cluster_known_nodes from the node's own CLUSTER INFO (1 = knows only itself).
	KnownNodes int
	// OwnsSlots reports whether the node's own view assigns slots to itself.
	OwnsSlots bool
	// DBSize is the number of keys held by the node.
	DBSize int64
}

// Pristine reports whether the node is a brand-new, empty cluster member: a master that only
// knows itself, owns no slots and holds no keys. That is the state of a freshly created pod.
func (s NodeState) Pristine() bool {
	return !s.IsReplica && s.KnownNodes <= 1 && !s.OwnsSlots && s.DBSize == 0
}

// GetNodeState collects the node's own view of its cluster identity and dataset.
func (c *Client) GetNodeState(ctx context.Context) (NodeState, error) {
	var state NodeState

	nodes, err := c.GetClusterNodes(ctx)
	if err != nil {
		return state, err
	}
	found := false
	for _, n := range nodes {
		if strings.Contains(n.Flags, "myself") {
			state.ID = n.ID
			state.IsReplica = strings.Contains(n.Flags, "slave")
			state.OwnsSlots = CountSlotsFromRanges(n.Slots) > 0
			found = true
			break
		}
	}
	if !found {
		return state, fmt.Errorf("node %s: could not find myself in CLUSTER NODES output", c.addr)
	}

	info, err := c.GetClusterInfo(ctx)
	if err != nil {
		return state, err
	}
	state.KnownNodes = info.KnownNodes

	size, err := c.client.DBSize(ctx).Result()
	if err != nil {
		return state, fmt.Errorf("DBSIZE on %s: %w", c.addr, err)
	}
	state.DBSize = size
	return state, nil
}

// ResetToPristine wipes the node's cluster identity and dataset so it behaves like a brand-new
// empty master, and persists that state so it survives a restart. It returns the node's new ID.
//
// The sequence is:
//   - FLUSHALL when the node is a master: CLUSTER RESET is rejected on a master holding keys
//     (a read-only replica rejects FLUSHALL instead, and is flushed by the reset itself);
//   - CLUSTER RESET HARD: forgets every other node, drops all slots, resets the config epoch and
//     generates a new node ID, rewriting nodes.conf;
//   - FLUSHALL again, now that the node is a writable master. Resetting a replica empties its
//     dataset in memory only, without recording it in the AOF, so with appendonly enabled a
//     restart would reload the stale keys and the node would claim their (now unassigned in its
//     view) slots. The explicit FLUSHALL is written to the AOF and prevents that;
//   - SAVE, so an RDB-only configuration does not reload a stale snapshot either.
//
// It is idempotent: running it on an already pristine node only rotates its ID.
func (c *Client) ResetToPristine(ctx context.Context) (string, error) {
	isReplica, err := c.IsReplica(ctx)
	if err != nil {
		return "", fmt.Errorf("checking role of node %s before reset: %w", c.addr, err)
	}
	if !isReplica {
		if err := c.FlushAll(ctx); err != nil {
			return "", fmt.Errorf("flushing node %s before reset: %w", c.addr, err)
		}
	}
	if err := c.ClusterReset(ctx, true); err != nil {
		return "", fmt.Errorf("resetting cluster state of node %s: %w", c.addr, err)
	}
	if err := c.FlushAll(ctx); err != nil {
		return "", fmt.Errorf("flushing node %s after reset: %w", c.addr, err)
	}
	if err := c.Save(ctx); err != nil {
		return "", fmt.Errorf("persisting empty dataset on node %s: %w", c.addr, err)
	}
	id, err := c.ClusterMyID(ctx)
	if err != nil {
		return "", fmt.Errorf("reading new ID of node %s after reset: %w", c.addr, err)
	}
	return id, nil
}

// ResetToPristineAndShutdown is ResetToPristine for a node that is about to be deleted, which it also shuts down, so
// that no client ever sees it as the empty primary that knows no other node it is between the reset and its
// deletion: a client that refreshed its slot map from it, or used it as its seed, failed a request with CLUSTERDOWN
// Hash slot not served (redkey-robin#169). The commands go in one pipeline: Redis runs the commands that one client
// sent together before it serves another, as long as none of them blocks the client, and SHUTDOWN NOSAVE makes it exit
// right after SAVE. Nor does it go back to its event loop, where it writes nodes.conf, so CLUSTER SAVECONFIG does.
//
// Redis exits without sending every reply, so the outcome of the pipeline is not read back. Two things keep it from
// doing harm when a command fails: the pod is a replica that cannot take a shard over in the meantime (the setting
// cluster-replica-no-failover is turned on before its role is read), so the FLUSHALL after the reset never runs on a
// primary with slots; and the pod that is recreated on the volume of a node that was not reset is not clean, which
// the upgrade resets in place.
//
// It returns an error, and the caller must not delete the pod, when the node did not get the pipeline: the node is
// then still running with its data. Once the node got it, the commands after one that failed still ran and the pod
// must be deleted all the same; the failure is returned as incomplete, for the caller to log.
func (c *Client) ResetToPristineAndShutdown(ctx context.Context) (incomplete, err error) {
	if err := c.ConfigSet(ctx, "cluster-replica-no-failover", "yes"); err != nil {
		return nil, fmt.Errorf("keeping node %s from a failover before its reset: %w", c.addr, err)
	}
	isReplica, err := c.IsReplica(ctx)
	if err != nil {
		_ = c.ConfigSet(ctx, "cluster-replica-no-failover", "no")
		return nil, fmt.Errorf("checking role of node %s before reset: %w", c.addr, err)
	}
	// Redis refuses SHUTDOWN while it writes the AOF of a full synchronization ("Writing initial AOF, can't exit"),
	// and would stay up reset; SHUTDOWN FORCE would leave the stale AOF on the volume. The caller tries again later.
	if rewriting, err := c.aofRewriting(ctx); err != nil || rewriting {
		_ = c.ConfigSet(ctx, "cluster-replica-no-failover", "no")
		if err != nil {
			return nil, fmt.Errorf("reading the persistence of node %s before its reset: %w", c.addr, err)
		}
		return nil, fmt.Errorf("node %s is rewriting its AOF; it is reset once that is over", c.addr)
	}

	// A connection that go-redis does not retry: SHUTDOWN closes it, and a retry would send the pipeline again to a
	// node that is gone, or to the one that the kubelet restarted.
	conn := goredis.NewClient(&goredis.Options{
		Addr: c.addr, Password: c.password, PoolSize: 1, MaxIdleConns: 1, MaxRetries: -1,
		DialTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 5 * time.Second,
		ContextTimeoutEnabled: true,
	})
	defer func() { _ = conn.Close() }()
	if err := conn.Ping(ctx).Err(); err != nil {
		_ = c.ConfigSet(ctx, "cluster-replica-no-failover", "no")
		return nil, fmt.Errorf("connecting to node %s before its reset: %w", c.addr, err)
	}

	// FLUSHALL ASYNC: a synchronous FLUSHALL frees the memory in a background thread and blocks only its client
	// meanwhile (Redis 7.4 and later), so Redis served other clients in the middle of the pipeline, with the node
	// already reset. ASYNC empties the keyspace at once and lets the pipeline go on.
	pipe := conn.Pipeline()
	if !isReplica {
		// CLUSTER RESET is rejected on a master holding keys. A read-only replica rejects FLUSHALL, and is flushed
		// by the reset itself.
		pipe.FlushAllAsync(ctx)
	}
	pipe.Do(ctx, "CLUSTER", "RESET", "HARD")
	// Resetting a replica empties its dataset in memory only, without recording it in the AOF (see ResetToPristine).
	pipe.FlushAllAsync(ctx)
	// Redis writes the nodes.conf of the reset before it goes back to its event loop, which it does not do here.
	pipe.Do(ctx, "CLUSTER", "SAVECONFIG")
	pipe.Save(ctx)
	pipe.ShutdownNoSave(ctx)
	cmds, _ := pipe.Exec(ctx)
	for _, cmd := range cmds {
		var redisErr goredis.Error
		switch cerr := cmd.Err(); {
		case cerr == nil:
		case isDialError(cerr):
			_ = c.ConfigSet(ctx, "cluster-replica-no-failover", "no")
			return nil, fmt.Errorf("sending the reset to node %s: %w", c.addr, cerr)
		case incomplete == nil && errors.As(cerr, &redisErr):
			incomplete = fmt.Errorf("%s on node %s: %w", strings.ToUpper(cmd.Name()), c.addr, cerr)
		}
	}
	return incomplete, nil
}

// isDialError reports whether err is a failure to open a connection, which means that nothing was sent.
func isDialError(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

// aofRewriting reports whether the node has an AOF rewrite in progress or scheduled.
func (c *Client) aofRewriting(ctx context.Context) (bool, error) {
	info, err := c.client.Info(ctx, "persistence").Result()
	if err != nil {
		return false, err
	}
	for line := range strings.SplitSeq(info, "\n") {
		key, value, _ := strings.Cut(strings.TrimSpace(line), ":")
		if (key == "aof_rewrite_in_progress" || key == "aof_rewrite_scheduled") && value == "1" {
			return true, nil
		}
	}
	return false, nil
}
