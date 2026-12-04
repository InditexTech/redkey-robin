// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package layout

import (
	"context"
	"fmt"
	"time"

	"github.com/inditextech/redkey-robin/internal/redis"
)

const pollInterval = 250 * time.Millisecond

// ReadNode returns the node's own view of itself.
func ReadNode(ctx context.Context, c *redis.Client) (Node, error) {
	self, err := c.GetMyself(ctx)
	if err != nil {
		return Node{}, err
	}
	return FromSelf(self), nil
}

// Promote turns the replica behind c into the primary of its shard with a coordinated
// CLUSTER FAILOVER and waits until it serves the slots. It refuses to start while the replication
// link is down: the coordinated failover needs the primary alive and the replica in sync, and it
// never loses acknowledged writes. If the failover does not complete, Redis aborts it and the old
// primary keeps serving.
func Promote(ctx context.Context, c *redis.Client, timeout time.Duration) error {
	up, err := c.ReplicaLinkUp(ctx)
	if err != nil {
		return err
	}
	if !up {
		return fmt.Errorf("replication link of %s is not up, not starting a failover", c.Addr())
	}
	if err := c.ClusterFailover(ctx); err != nil {
		return err
	}
	return poll(ctx, timeout, func() bool {
		n, err := ReadNode(ctx, c)
		return err == nil && n.ServesSlots()
	}, fmt.Sprintf("%s did not become a primary serving slots", c.Addr()))
}

// Attach makes the node behind c, which must not own slots, a replica of primaryID and waits until
// its replication link is up.
func Attach(ctx context.Context, c *redis.Client, primaryID string, timeout time.Duration) error {
	if err := c.ClusterReplicate(ctx, primaryID); err != nil {
		return err
	}
	return poll(ctx, timeout, func() bool {
		up, err := c.ReplicaLinkUp(ctx)
		return err == nil && up
	}, fmt.Sprintf("replication link of %s to %s is not up", c.Addr(), primaryID))
}

// poll calls cond until it returns true, the timeout expires or ctx is done.
func poll(ctx context.Context, timeout time.Duration, cond func() bool, failure string) error {
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s after %s", failure, timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}
