// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"fmt"
	"strconv"
)

// NoFailoverParam is the Redis setting that keeps a replica from taking its primary's shard over by itself when the
// primary is flagged as failing. A manual CLUSTER FAILOVER (coordinated or TAKEOVER) still works with it on.
const NoFailoverParam = "cluster-replica-no-failover"

// ClusterReplicateGuarded is ClusterReplicate for a node that may not be a copy of the shard of the new primary: it
// turns NoFailoverParam on first, when the node is not a brand-new one, and leaves it on for ReleaseFailover to turn
// off once the node has synced.
//
// Until the full synchronization with the new primary has loaded, the node keeps the dataset and the replication
// offset of what it was before: a replica of another shard, or a primary that was drained. If the new primary dies in
// that window, Redis ranks the replicas of the shard by replication offset, which means nothing across replication
// streams, and elects that node. The real replicas of the shard then synchronize from it and flush their copy
// (redkey-robin#228). A node that has never replicated nor been written to has nothing to protect, and the setting
// would only slow down the failover of its shard until it is turned off.
func (c *Client) ClusterReplicateGuarded(ctx context.Context, primaryID string) error {
	info, err := c.client.Info(ctx, "replication").Result()
	if err != nil {
		return fmt.Errorf("INFO replication on %s: %w", c.addr, err)
	}
	fields := ParseInfoAll(info)
	offset, _ := strconv.ParseInt(fields["master_repl_offset"], 10, 64)
	if fields["role"] == replicaRole || offset > 0 {
		if err := c.ConfigSet(ctx, NoFailoverParam, "yes"); err != nil {
			return err
		}
	}
	return c.ClusterReplicate(ctx, primaryID)
}

// ReleaseFailover turns NoFailoverParam off when the node can no longer win an election that it must not: it is a
// primary, or a replica whose link to its primary is up and has finished the synchronization, so that its dataset and
// replication stream are the ones of the shard. It reports whether it turned the setting off. A node that has it off
// already costs one CONFIG GET.
func (c *Client) ReleaseFailover(ctx context.Context) (bool, error) {
	values, err := c.client.ConfigGet(ctx, NoFailoverParam).Result()
	if err != nil {
		return false, fmt.Errorf("CONFIG GET %s on %s: %w", NoFailoverParam, c.addr, err)
	}
	if values[NoFailoverParam] != "yes" {
		return false, nil
	}
	st, err := c.GetSelfState(ctx)
	if err != nil {
		return false, err
	}
	if !st.Master && (!st.LinkUp || st.Syncing) {
		return false, nil
	}
	if err := c.ConfigSet(ctx, NoFailoverParam, "no"); err != nil {
		return false, err
	}
	return true, nil
}
