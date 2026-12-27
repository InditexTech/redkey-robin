// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ErrRebalanceStalled is the cause of a redis-cli --cluster rebalance that Robin cancelled because it waited for a
// slot migration that no node of the cluster is running any more (redkey-robin#142).
var ErrRebalanceStalled = errors.New("redis-cli --cluster rebalance stalled")

// ErrMigrationsInProgress is the error of a rebalance that was not started because a slot migration task of the
// cluster is still in progress (redkey-robin#175). A task runs inside Redis and outlives the redis-cli that created
// it: one that a previous Robin started, or that an attempt cut short by its timeout left behind, keeps moving its
// slots, and a rebalance that asked a node to import an overlapping range was refused (`overlapping import exists`)
// on every attempt. The rebalance waits for it instead.
var ErrMigrationsInProgress = errors.New("a slot migration is in progress")

var (
	// rebalanceStallLimit is how long a rebalance may go without any slot migration task running or finishing before it
	// is taken as stalled. redis-cli starts the next task within milliseconds of the end of the previous one and ends
	// within seconds of the last one, so a minute of nothing is not a rebalance that works.
	rebalanceStallLimit = time.Minute
	// rebalanceWatchInterval is how often the migration tasks of the cluster are read while a rebalance runs.
	rebalanceWatchInterval = 5 * time.Second
	// migrationPollTimeout bounds the read of the tasks of one node.
	migrationPollTimeout = 3 * time.Second
	// rebalancePrecheckTimeout bounds the read of the tasks of the cluster before a rebalance, which looks for those
	// still in progress (redkey-robin#175). The nodes answer in milliseconds; one that does not must not take the time
	// of the rebalance, which then starts as it did before.
	rebalancePrecheckTimeout = time.Second
)

// MigrationTask is an atomic slot migration (ASM) task, as CLUSTER MIGRATION STATUS reports it.
type MigrationTask struct {
	ID    string
	State string
	// Operation is "import" on the node that imports the slots and "migrate" on the node they come from.
	Operation string
	Slots     string
	// Source and Dest are the IDs of the nodes the slots move between. A task resolves its source again from the
	// owner of the slots when it retries, so after a failover it imports from the promoted replica.
	Source    string
	Dest      string
	LastError string
	Retries   int
}

// Terminal reports whether the task is over: the only states redis-cli waits for are completed and canceled, and a
// task that failed is retried by the node that imports it, so it is still running. The retry is that node's: when it
// restarted it lost the task and nothing retries the one that its source keeps (see OrphanMigrations).
func (t MigrationTask) Terminal() bool {
	return t.State == "completed" || t.State == "canceled"
}

// ClusterMigrationCancel cancels a slot migration task on this node. Cancelling it on the node that migrates the slots
// does not stop the node that imports them, which keeps retrying until it is cancelled there.
func (c *Client) ClusterMigrationCancel(ctx context.Context, id string) error {
	if err := c.client.Do(ctx, "CLUSTER", "MIGRATION", "CANCEL", "ID", id).Err(); err != nil {
		return fmt.Errorf("CLUSTER MIGRATION CANCEL ID %s on %s: %w", id, c.addr, err)
	}
	return nil
}

// ClusterMigrationTasks returns the slot migration tasks that this node knows, which are those it is the source or the
// target of. It fails on a server without atomic slot migration.
func (c *Client) ClusterMigrationTasks(ctx context.Context) ([]MigrationTask, error) {
	reply, err := c.client.Do(ctx, "CLUSTER", "MIGRATION", "STATUS", "ALL").Result()
	if err != nil {
		return nil, fmt.Errorf("CLUSTER MIGRATION STATUS ALL on %s: %w", c.addr, err)
	}
	return parseMigrationTasks(reply), nil
}

// parseMigrationTasks reads the reply of CLUSTER MIGRATION STATUS: a list of tasks, each a map (RESP3) or a flat list of
// field and value (RESP2).
func parseMigrationTasks(reply any) []MigrationTask {
	list, _ := reply.([]any)
	tasks := make([]MigrationTask, 0, len(list))
	for _, item := range list {
		fields := map[string]string{}
		switch v := item.(type) {
		case map[any]any:
			for k, val := range v {
				fields[fmt.Sprint(k)] = fmt.Sprint(val)
			}
		case map[string]any:
			for k, val := range v {
				fields[k] = fmt.Sprint(val)
			}
		case []any:
			for i := 0; i+1 < len(v); i += 2 {
				fields[fmt.Sprint(v[i])] = fmt.Sprint(v[i+1])
			}
		}
		if id := fields["id"]; id != "" {
			retries, _ := strconv.Atoi(fields["retries"])
			tasks = append(tasks, MigrationTask{
				ID: id, State: fields["state"], Operation: fields["operation"], Slots: fields["slots"],
				Source: fields["source"], Dest: fields["dest"], LastError: fields["last_error"], Retries: retries,
			})
		}
	}
	return tasks
}

// clusterMigrationTasks returns the migration tasks of the cluster: those of every primary that this node lists and
// that is not failing, joined by ID. A task is running while any node that knows it says so. A primary that does not
// answer is left out: the task it is part of shows on the other node it migrates between.
func (c *Client) clusterMigrationTasks(ctx context.Context) ([]MigrationTask, error) {
	nodes, err := c.GetClusterNodes(ctx)
	if err != nil {
		return nil, err
	}
	byID := map[string]MigrationTask{}
	answered := 0
	for _, n := range nodes {
		if !strings.Contains(n.Flags, "master") || hasAnyFlag(n.Flags, "fail", "fail?", "noaddr") {
			continue
		}
		addr, _, _ := strings.Cut(n.Addr, "@")
		if _, _, splitErr := net.SplitHostPort(addr); splitErr != nil {
			continue
		}
		nodeCtx, cancel := context.WithTimeout(ctx, migrationPollTimeout)
		node := c
		if addr != c.addr {
			node = NewClient(addr, c.password)
		}
		tasks, taskErr := node.ClusterMigrationTasks(nodeCtx)
		cancel()
		if node != c {
			_ = node.Close()
		}
		if taskErr != nil {
			continue
		}
		answered++
		for _, t := range tasks {
			if known, ok := byID[t.ID]; !ok || (known.Terminal() && !t.Terminal()) {
				byID[t.ID] = t
			}
		}
	}
	if answered == 0 {
		return nil, fmt.Errorf("no primary of the cluster answered CLUSTER MIGRATION STATUS from %s", c.addr)
	}
	tasks := make([]MigrationTask, 0, len(byID))
	for _, t := range byID {
		tasks = append(tasks, t)
	}
	return tasks, nil
}

// stallDetector decides that a rebalance that works through slot migration tasks has stalled: it has run some, and for
// longer than limit none has started, run or finished. It sees the tasks that were not there when the rebalance
// started, and it does not judge a rebalance that has not run any yet, or one that does not use them.
type stallDetector struct {
	limit    time.Duration
	baseline map[string]struct{}
	done     map[string]struct{}
	seen     bool
	activity time.Time
}

func newStallDetector(now time.Time, limit time.Duration, baseline []MigrationTask) *stallDetector {
	d := &stallDetector{limit: limit, baseline: map[string]struct{}{}, done: map[string]struct{}{}, activity: now}
	for _, t := range baseline {
		d.baseline[t.ID] = struct{}{}
	}
	return d
}

// observe takes the tasks of the cluster at now and reports whether the rebalance has stalled.
func (d *stallDetector) observe(now time.Time, tasks []MigrationTask) bool {
	for _, t := range tasks {
		if _, old := d.baseline[t.ID]; old {
			continue
		}
		d.seen = true
		if !t.Terminal() {
			d.activity = now
			continue
		}
		if _, counted := d.done[t.ID]; !counted {
			d.done[t.ID] = struct{}{}
			d.activity = now
		}
	}
	return d.seen && now.Sub(d.activity) >= d.limit
}

// watchRebalance reads the migration tasks of the cluster while a redis-cli --cluster rebalance runs and cancels it
// with ErrRebalanceStalled when it has stalled. redis-cli waits for each task until both the target and the node it
// took for the source report it completed, for up to an hour; a failover after it read the topology leaves it asking
// a node that never knew the task (redkey-robin#142), and Robin does nothing else meanwhile. It returns a function that
// stops the watch.
//
// Without atomic slot migration on the servers there are no tasks and nothing to judge: the first read fails and the
// watch ends.
//
// The tasks that exist before the rebalance are not its own. baseline has them when they were read before redis-cli
// started (haveBaseline); otherwise the watch reads them itself, without delaying redis-cli, and a task that a fast
// redis-cli created before that read counts as old, which only means that the watch judges less, never more.
func (c *Client) watchRebalance(
	ctx context.Context, cancel context.CancelCauseFunc, baseline []MigrationTask, haveBaseline bool,
) (stop func()) {
	poll := c.clusterMigrationTasks
	if c.pollTasks != nil {
		poll = c.pollTasks
	}
	watchCtx, stopWatch := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if !haveBaseline {
			baselineCtx, baselineCancel := context.WithTimeout(watchCtx, 2*migrationPollTimeout)
			var err error
			baseline, err = poll(baselineCtx)
			baselineCancel()
			if err != nil {
				return
			}
		}
		detector := newStallDetector(time.Now(), rebalanceStallLimit, baseline)
		ticker := time.NewTicker(rebalanceWatchInterval)
		defer ticker.Stop()
		for {
			select {
			case <-watchCtx.Done():
				return
			case <-ticker.C:
			}
			pollCtx, pollCancel := context.WithTimeout(watchCtx, 2*migrationPollTimeout)
			tasks, pollErr := poll(pollCtx)
			pollCancel()
			if pollErr != nil {
				// What it cannot read says nothing, and it is not activity either: the node that cannot answer is often
				// the one redis-cli is stuck asking (an old primary that is now a replica loading its data), and the
				// stall has to be counted from the last thing that was seen.
				tasks = nil
			}
			if detector.observe(time.Now(), tasks) {
				cancel(fmt.Errorf("%w: no slot migration task started, ran or finished for %s while redis-cli kept waiting",
					ErrRebalanceStalled, rebalanceStallLimit))
				return
			}
		}
	}()
	return func() {
		stopWatch()
		wg.Wait()
	}
}

// MigrationsInProgressError is ErrMigrationsInProgress with the tasks that the rebalance waits for.
type MigrationsInProgressError struct {
	Tasks []MigrationTask
}

func (e *MigrationsInProgressError) Error() string {
	parts := make([]string, 0, len(e.Tasks))
	for _, t := range e.Tasks {
		parts = append(parts, fmt.Sprintf("%s of slots %s from %s to %s (task %s, %s)",
			t.Operation, t.Slots, shortID(t.Source), shortID(t.Dest), shortID(t.ID), t.State))
	}
	return fmt.Sprintf("%s: %s", ErrMigrationsInProgress, strings.Join(parts, "; "))
}

func (e *MigrationsInProgressError) Unwrap() error { return ErrMigrationsInProgress }

func shortID(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

// migrationsBeforeRebalance reads the migration tasks of the cluster before a rebalance starts, within
// rebalancePrecheckTimeout: all of them, the baseline of the stall watch, and those still in progress, which the
// rebalance must wait for. ok is false when they could not be read: no atomic slot migration on the servers, or a node
// that does not answer in time.
func (c *Client) migrationsBeforeRebalance(ctx context.Context) (tasks, running []MigrationTask, ok bool) {
	poll := c.clusterMigrationTasks
	if c.pollTasks != nil {
		poll = c.pollTasks
	}
	checkCtx, cancel := context.WithTimeout(ctx, rebalancePrecheckTimeout)
	defer cancel()
	tasks, err := poll(checkCtx)
	if err != nil {
		return nil, nil, false
	}
	if !slices.ContainsFunc(tasks, func(t MigrationTask) bool { return !t.Terminal() }) {
		return tasks, nil, true
	}
	// A task with an end that is gone is not in progress: the orphan sweep cancels it (redkey-robin#153). When the view
	// cannot be read none is, and the rebalance starts as before.
	view, err := c.GetClusterNodes(checkCtx)
	if err != nil {
		return tasks, nil, true
	}
	return tasks, inProgress(tasks, view), true
}

// hasAnyFlag reports whether the comma separated flags of a CLUSTER NODES entry include any of want. The flags are
// compared whole: `nofailover` contains "fail" and is not a failure (redkey-robin#233).
func hasAnyFlag(flags string, want ...string) bool {
	return slices.ContainsFunc(strings.Split(flags, ","), func(f string) bool { return slices.Contains(want, f) })
}

// inProgress keeps the tasks that are not over and whose source and destination are nodes of the view that are not
// failing and have an address.
func inProgress(tasks []MigrationTask, view []ClusterNode) []MigrationTask {
	alive := map[string]bool{}
	for _, n := range view {
		flags := strings.Split(n.Flags, ",")
		if slices.Contains(flags, "fail") || slices.Contains(flags, "noaddr") || slices.Contains(flags, "handshake") {
			continue
		}
		if addr, _, _ := strings.Cut(n.Addr, "@"); addr == "" || strings.HasPrefix(addr, ":") {
			continue
		}
		alive[n.ID] = true
	}
	var running []MigrationTask
	for _, t := range tasks {
		if !t.Terminal() && alive[t.Source] && alive[t.Dest] {
			running = append(running, t)
		}
	}
	sort.Slice(running, func(i, j int) bool { return running[i].ID < running[j].ID })
	return running
}
