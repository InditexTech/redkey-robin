// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"log/slog"
	"slices"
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

// orphanReport is what Sweep read from one node: the tasks it reports and, when it reports any, its view of the cluster.
// read is false when the node did not answer, which says nothing about it.
type orphanReport struct {
	tasks []redis.MigrationTask
	view  []redis.ClusterNode
	read  bool
}

// migrationLostByPeer reports whether a migration that failed has been lost by its destination: the node it migrates
// to is alive, answered, and lists no task with its ID (redkey-robin#207). The node that imports retries a task, and
// the tasks live in memory: a destination that restarted (a persistent pod comes back with its data and its node ID,
// not with its tasks) has none, so nothing retries the one that the source keeps, which stays `failed` with no retries
// for ever and takes the rebalance for a migration in progress. reports are by the address clients reach a node at.
// Only a migration that failed is judged: an import retries by itself, and a task in any other state is running.
func migrationLostByPeer(task redis.MigrationTask, view []redis.ClusterNode, reports map[string]*orphanReport) bool {
	if task.Operation != "migrate" || task.State != "failed" {
		return false
	}
	for i := range view {
		if view[i].ID != task.Dest {
			continue
		}
		if hasAnyFlag(view[i].Flags, "fail", "fail?", "noaddr", "handshake") {
			return false // gone, which migrationPeerGone says
		}
		peer, ok := reports[clientAddress(view[i])]
		if !ok || !peer.read {
			return false
		}
		return !slices.ContainsFunc(peer.tasks, func(t redis.MigrationTask) bool { return t.ID == task.ID })
	}
	return false
}

// due records which open tasks the node at addr reports at now with their other end gone, and returns those whose
// other end has been gone for at least the limit. A task whose other end is back, or that is over or no longer
// reported, is forgotten.
func (o *OrphanMigrations) due(now time.Time, addr string, tasks []redis.MigrationTask, view []redis.ClusterNode) []redis.MigrationTask {
	return o.dueWhere(now, addr, tasks, func(t redis.MigrationTask) bool { return migrationPeerGone(t, view) })
}

// dueWhere is due with the judgement of whether the other end of a task is gone.
func (o *OrphanMigrations) dueWhere(
	now time.Time, addr string, tasks []redis.MigrationTask, gone func(redis.MigrationTask) bool,
) []redis.MigrationTask {
	o.mu.Lock()
	defer o.mu.Unlock()
	previous := o.peerGoneSince[addr]
	current := map[string]time.Time{}
	var due []redis.MigrationTask
	for _, t := range tasks {
		if t.Terminal() || !gone(t) {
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

// Sweep reads the slot migration tasks and the cluster view of every node at addrs, all at once, and then cancels on
// each node the tasks whose other end has been gone for the limit, or that their destination lost. It returns the
// tasks it cancelled. A node that does not answer, or that has no atomic slot migration (Redis before 8.4), is
// skipped. The nodes are read before any is judged because a migration that failed is judged against the tasks of its
// destination.
func (o *OrphanMigrations) Sweep(ctx context.Context, addrs []string, password string) []redis.MigrationTask {
	o.forgetOthers(addrs)
	var (
		mu      sync.Mutex
		reports = make(map[string]*orphanReport, len(addrs))
		wg      sync.WaitGroup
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
			report := &orphanReport{tasks: tasks, read: true}
			if len(tasks) > 0 {
				if report.view, err = c.GetClusterNodes(nodeCtx); err != nil {
					o.logger.Debug("Cannot read the cluster view of a node", "addr", addr, "error", err)
					report.view = nil
				}
			}
			mu.Lock()
			reports[addr] = report
			mu.Unlock()
		})
	}
	wg.Wait()

	var cancelled []redis.MigrationTask
	for _, addr := range addrs {
		report, ok := reports[addr]
		if !ok {
			continue
		}
		if len(report.tasks) == 0 {
			o.due(time.Now(), addr, nil, nil)
			continue
		}
		if report.view == nil {
			continue
		}
		gone := func(t redis.MigrationTask) bool {
			return migrationPeerGone(t, report.view) || migrationLostByPeer(t, report.view, reports)
		}
		due := o.dueWhere(time.Now(), addr, report.tasks, gone)
		if len(due) == 0 {
			continue
		}
		cancelled = append(cancelled, o.cancel(ctx, addr, password, due)...)
	}
	return cancelled
}

// cancel cancels the tasks on the node at addr and returns the ones it cancelled.
func (o *OrphanMigrations) cancel(ctx context.Context, addr, password string, tasks []redis.MigrationTask) []redis.MigrationTask {
	nodeCtx, stop := context.WithTimeout(ctx, orphanMigrationReadTimeout)
	defer stop()
	c := o.connect(addr, password)
	defer func() { _ = c.Close() }()
	var cancelled []redis.MigrationTask
	for _, t := range tasks {
		if err := c.ClusterMigrationCancel(nodeCtx, t.ID); err != nil {
			o.logger.Warn("Failed to cancel an orphan slot migration task", "addr", addr, "task", t.ID, "error", err)
			continue
		}
		o.logger.Warn("Cancelled a slot migration task whose other end is gone or lost it",
			"addr", addr, "task", t.ID, "operation", t.Operation, "slots", t.Slots, "state", t.State,
			"source", t.Source, "dest", t.Dest, "retries", t.Retries, "lastError", t.LastError, "goneFor", o.limit)
		cancelled = append(cancelled, t)
	}
	return cancelled
}
