// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"fmt"

	goredis "github.com/redis/go-redis/v9"
)

// ReplicationStatus reads the replication link of the node from INFO replication, whatever its cluster role.
// GetReplicaLink reads it only for a node that the cluster lists as a replica.
func (c *Client) ReplicationStatus(ctx context.Context) (ReplicaLink, error) {
	info, err := c.client.Info(ctx, "replication").Result()
	if err != nil {
		return ReplicaLink{}, fmt.Errorf("INFO replication on %s: %w", c.addr, err)
	}
	return ParseReplicaLink(info), nil
}

// ResetSplitRole turns a node that is a primary without slots for the cluster but still replicates into an empty
// node that is a member of no cluster, keeping its ID. Redis leaves a replica so when a late message of its former
// primary says that it follows it, and nothing else ends it: CLUSTER RESET refuses a primary with keys, FLUSHALL a
// read-only replica and CLUSTER REPLICATE a node with keys (redkey-robin#256).
//
// CLUSTER REPLICATE to any primary, which takes the empty node, makes it a replica for the cluster too, and only
// then does CLUSTER RESET stop its replication and empty it. Without the reset, Redis resumes the replication from
// where it was and the node would be a replica that lost its keys. It all goes in one transaction, so no command of
// the replication stream runs in between.
func (c *Client) ResetSplitRole(ctx context.Context, primaryID string) error {
	readOnly, err := c.client.ConfigGet(ctx, "replica-read-only").Result()
	if err != nil {
		return fmt.Errorf("reading replica-read-only of %s: %w", c.addr, err)
	}
	// Redis refuses a write of a read-only replica when it is queued, so the setting cannot go in the transaction.
	if err := c.ConfigSet(ctx, "replica-read-only", "no"); err != nil {
		return err
	}
	if value := readOnly["replica-read-only"]; value != "" && value != "no" {
		defer func() { _ = c.ConfigSet(context.WithoutCancel(ctx), "replica-read-only", value) }()
	}
	if _, err := c.client.TxPipelined(ctx, func(p goredis.Pipeliner) error {
		p.FlushAll(ctx)
		p.Do(ctx, "CLUSTER", "REPLICATE", primaryID)
		p.Do(ctx, "CLUSTER", "RESET", "SOFT")
		// The reset empties the node only in memory: this one is recorded in the AOF (see ResetToPristine).
		p.FlushAll(ctx)
		return nil
	}); err != nil {
		return fmt.Errorf("resetting the split role of %s: %w", c.addr, err)
	}
	return c.Save(ctx)
}
