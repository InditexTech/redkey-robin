// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/inditextech/redkey-robin/internal/redis"
)

var (
	// orphanMigrationLimit is how long the node at the other end of a slot migration task may be gone before Robin
	// cancels the task. A failover of a primary with replicas takes about cluster-node-timeout, after which the task
	// imports from the promoted replica; a persistent pod that is restarted comes back within a minute.
	orphanMigrationLimit = 2 * time.Minute
	// orphanMigrationReadTimeout bounds the reads and the cancellations on one node.
	orphanMigrationReadTimeout = 3 * time.Second
)

// OrphanMigrations cancels the atomic slot migration tasks whose other end is gone. A task runs inside Redis and
// outlives the redis-cli --cluster rebalance that created it, and Redis retries a failed one, resolving its source
// again from the owner of the slots. When that owner is gone and nothing takes its slots over (a cluster without
// replicas whose pod was deleted during a drain) the task is retried until the node comes back: in a chaos soak one was
// retried about 5900 times in three hours, once against a pod of another namespace that had taken the IP
// (redkey-robin#153). Meanwhile it keeps its node from importing those slots again (`overlapping import exists`), and
// if the node comes back much later the task completes and moves slots that no operation asked to move.
//
// The state of such a task says little: against an address that no longer answers each retry waits for the connection
// to time out, so it is `connecting` most of the time and `failed` only in between. What tells it apart from a task
// that progresses is the node at its other end, in the view of the node that reports it: for an import, the node that
// owns its slots now; for a migration, the node that imports them. A task is cancelled, on the node that reports it,
// once that node has been missing from the view, failing or without an address for orphanMigrationLimit in a row. Robin
// runs every rebalance inside a reconcile cycle and sweeps between cycles, so it never cancels a task of a redis-cli
// that is running, and an operation that needs the slots again creates a new task.
type OrphanMigrations struct {
	limit   time.Duration
	logger  *slog.Logger
	connect func(addr, password string) *redis.Client

	mu sync.Mutex
	// peerGoneSince is when the other end of each task was first seen gone, by the address of the node that reports
	// the task and the task ID.
	peerGoneSince map[string]map[string]time.Time
}

// NewOrphanMigrations creates a sweeper that cancels the tasks whose other end has been gone for limit.
func NewOrphanMigrations(limit time.Duration, logger *slog.Logger) *OrphanMigrations {
	if logger == nil {
		logger = slog.Default()
	}
	return &OrphanMigrations{
		limit:         limit,
		logger:        logger,
		connect:       redis.NewClient,
		peerGoneSince: map[string]map[string]time.Time{},
	}
}

// migrationPeerGone reports whether the node at the other end of the task is gone in view, the CLUSTER NODES of the
// node that reports it: for an import, the node that owns its first slot (the task takes its source from it); for a
// migration, the node it migrates to. It is gone when view does not list it, or lists it failing or without an
// address. A task whose slots cannot be read, or whose slots the reporting node already owns, is not judged.
func migrationPeerGone(task redis.MigrationTask, view []redis.ClusterNode) bool {
	var peer *redis.ClusterNode
	switch task.Operation {
	case "import":
		ranges, err := redis.ParseSlotRanges(task.Slots)
		if err != nil || len(ranges) == 0 {
			return false
		}
		slot := ranges[0].Start
		for i := range view {
			if !hasAnyFlag(view[i].Flags, "master") {
				continue
			}
			for _, rng := range redis.OwnedSlotRanges(view[i].Slots) {
				if slot >= rng.Start && slot <= rng.End {
					peer = &view[i]
				}
			}
		}
		if peer != nil && hasAnyFlag(peer.Flags, "myself") {
			return false
		}
	case "migrate":
		for i := range view {
			if view[i].ID == task.Dest {
				peer = &view[i]
			}
		}
	default:
		return false
	}
	return peer == nil || hasAnyFlag(peer.Flags, "fail", "fail?", "noaddr")
}

// due records which open tasks the node at addr reports at now with their other end gone, and returns those whose
// other end has been gone for at least the limit. A task whose other end is back, or that is over or no longer
// reported, is forgotten.
func (o *OrphanMigrations) due(now time.Time, addr string, tasks []redis.MigrationTask, view []redis.ClusterNode) []redis.MigrationTask {
	o.mu.Lock()
	defer o.mu.Unlock()
	previous := o.peerGoneSince[addr]
	current := map[string]time.Time{}
	var due []redis.MigrationTask
	for _, t := range tasks {
		if t.Terminal() || !migrationPeerGone(t, view) {
			continue
		}
		since, ok := previous[t.ID]
		if !ok {
			since = now
		}
		current[t.ID] = since
		if now.Sub(since) >= o.limit {
			due = append(due, t)
		}
	}
	if len(current) == 0 {
		delete(o.peerGoneSince, addr)
	} else {
		o.peerGoneSince[addr] = current
	}
	return due
}

// forgetOthers drops what it knows of the nodes that are not in addrs: a pod that was replaced has a new address.
func (o *OrphanMigrations) forgetOthers(addrs []string) {
	keep := make(map[string]struct{}, len(addrs))
	for _, a := range addrs {
		keep[a] = struct{}{}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	for a := range o.peerGoneSince {
		if _, ok := keep[a]; !ok {
			delete(o.peerGoneSince, a)
		}
	}
}

// Sweep reads the slot migration tasks and the cluster view of every node at addrs, all at once, and cancels on each
// node the tasks whose other end has been gone for the limit. It returns the tasks it cancelled. A node that does not
// answer, or that has no atomic slot migration (Redis before 8.4), is skipped.
func (o *OrphanMigrations) Sweep(ctx context.Context, addrs []string, password string) []redis.MigrationTask {
	o.forgetOthers(addrs)
	var (
		mu        sync.Mutex
		cancelled []redis.MigrationTask
		wg        sync.WaitGroup
	)
	for _, addr := range addrs {
		wg.Go(func() {
			nodeCtx, cancel := context.WithTimeout(ctx, orphanMigrationReadTimeout)
			defer cancel()
			c := o.connect(addr, password)
			defer func() { _ = c.Close() }()
			tasks, err := c.ClusterMigrationTasks(nodeCtx)
			if err != nil {
				o.logger.Debug("Cannot read the slot migration tasks of a node", "addr", addr, "error", err)
				return
			}
			if len(tasks) == 0 {
				o.due(time.Now(), addr, nil, nil)
				return
			}
			view, err := c.GetClusterNodes(nodeCtx)
			if err != nil {
				o.logger.Debug("Cannot read the cluster view of a node", "addr", addr, "error", err)
				return
			}
			for _, t := range o.due(time.Now(), addr, tasks, view) {
				if err := c.ClusterMigrationCancel(nodeCtx, t.ID); err != nil {
					o.logger.Warn("Failed to cancel an orphan slot migration task", "addr", addr, "task", t.ID, "error", err)
					continue
				}
				o.logger.Warn("Cancelled a slot migration task whose other end is gone",
					"addr", addr, "task", t.ID, "operation", t.Operation, "slots", t.Slots, "state", t.State,
					"source", t.Source, "dest", t.Dest, "retries", t.Retries, "lastError", t.LastError, "goneFor", o.limit)
				mu.Lock()
				cancelled = append(cancelled, t)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return cancelled
}
