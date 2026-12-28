// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package upgrade

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/inditextech/redkey-robin/internal/redis"
)

// PodInput is the Kubernetes view of one pod of the cluster.
type PodInput struct {
	Ordinal int
	Exists  bool
	// Up is whether the Redis container of the pod runs and has an address. It is not the Ready condition, which can
	// depend on the state of the whole cluster (redkey-robin#213).
	Up          bool
	Terminating bool
	// Current reports whether the pod runs the StatefulSet's desired pod template revision.
	Current bool
	// OOMKilled reports whether the Redis container was last terminated by an OOM kill.
	OOMKilled bool
	// Addr is the pod's Redis address (host:port), empty when the pod has no IP.
	Addr string
}

// Env is the environment the engine acts on: Kubernetes in Robin, a simulation in tests.
type Env interface {
	// Pods returns the pods of the cluster, regular and extra.
	Pods(ctx context.Context) ([]PodInput, error)
	// DeletePod deletes a pod so the StatefulSet recreates it with the current template.
	DeletePod(ctx context.Context, ordinal int) error
	// HealMembership forgets the entries of deleted pods and meets live pods missing from the
	// cluster. It reports whether the membership changed.
	HealMembership(ctx context.Context) (bool, error)
	// PromoteReplicasOfDeadPrimaries promotes the synced replica of every primary that the cluster flags as failed
	// and whose pod is gone, and reports whether it promoted one. Unlike HealMembership it runs while a pod is not
	// up.
	PromoteReplicasOfDeadPrimaries(ctx context.Context) (bool, error)
	// LoadRecord returns the persisted record, nil when none exists.
	LoadRecord(ctx context.Context) (*Record, error)
	// SaveRecord persists the record in a single write.
	SaveRecord(ctx context.Context, rec *Record) error
	// DeleteRecord removes the persisted record.
	DeleteRecord(ctx context.Context) error
	// SetStatus mirrors the progress on the RedkeyConfig status (best effort).
	SetStatus(ctx context.Context, substatus string, partition int)
}

// Config describes the cluster being upgraded.
type Config struct {
	Primaries          int
	ReplicasPerPrimary int
	Ephemeral          bool
	Password           string
	// ConfigName and ConfigUID identify the RedkeyConfig being applied; a record of another
	// configuration is discarded.
	ConfigName string
	ConfigUID  string
	// FailoverTimeout bounds how long a failover is awaited within one step (default 15s).
	FailoverTimeout time.Duration
	Logger          *slog.Logger
}

// Engine runs the shard-by-shard Rolling N+1 upgrade one step at a time. It keeps no state between
// steps: everything comes from the environment, so a new engine resumes where the previous one was.
type Engine struct {
	cfg Config
	env Env
	// deleted are the pods that this step has already deleted: the snapshot that its actions run on still shows them
	// as reachable, and a call to one waits for the dial timeouts of the client (redkey-robin#150).
	deleted map[int]bool
}

// NewEngine creates an engine.
func NewEngine(cfg Config, env Env) *Engine {
	if cfg.FailoverTimeout == 0 {
		cfg.FailoverTimeout = 15 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Engine{cfg: cfg, env: env}
}

// Result is the outcome of one step.
type Result struct {
	// Progress reports that the step changed something and the next one can run right away.
	Progress bool
	// Done reports that every shard is upgraded and the extra pods can be removed.
	Done bool
	// Wait explains why nothing could be done yet.
	Wait string
	// Blocked explains why the upgrade cannot continue safely without intervention.
	Blocked string
}

// Step inspects the cluster, decides the next step and runs it.
func (e *Engine) Step(ctx context.Context) (Result, error) {
	e.deleted = nil
	inputs, err := e.env.Pods(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("listing pods: %w", err)
	}
	rec, err := e.env.LoadRecord(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("loading upgrade record: %w", err)
	}
	if rec != nil && !rec.Matches(e.cfg.ConfigName, e.cfg.ConfigUID) {
		e.cfg.Logger.Info("Rolling upgrade: discarding the record of another configuration",
			"recordConfig", rec.Config, "recordUID", rec.ConfigUID, "recordVersion", rec.Version)
		if err := e.env.DeleteRecord(ctx); err != nil {
			return Result{}, fmt.Errorf("deleting stale upgrade record: %w", err)
		}
		rec = nil
	}
	if rec != nil && rec.Phase == PhaseDone {
		e.env.SetStatus(ctx, SubstatusRemovingExtraNode, 0)
		return Result{Done: true}, nil
	}

	if allPodsUp(inputs, e.total()) {
		changed, err := e.env.HealMembership(ctx)
		if err != nil {
			e.cfg.Logger.Warn("Rolling upgrade: failed to heal cluster membership, continuing", "error", err)
		} else if changed {
			return Result{Progress: true}, nil
		}
	} else if promoted, err := e.env.PromoteReplicasOfDeadPrimaries(ctx); err != nil {
		e.cfg.Logger.Warn("Rolling upgrade: failed to promote the replicas of dead primaries, continuing", "error", err)
	} else if promoted {
		// A shard whose primary is gone has no node that serves it, and the pod that the step waits for may be the
		// one that replaces that primary: its replica takes over now instead of when every pod is up (#164).
		return Result{Progress: true}, nil
	}

	snap := Inspect(ctx, e.cfg.Primaries, e.cfg.ReplicasPerPrimary, inputs, e.cfg.Password)
	snap.Ephemeral = e.cfg.Ephemeral
	e.syncNoFailover(ctx, snap)
	d := Plan(Input{Snapshot: snap, Record: rec, Config: e.cfg.ConfigName, ConfigUID: e.cfg.ConfigUID})

	if d.Record != nil {
		if err := e.env.SaveRecord(ctx, d.Record); err != nil {
			return Result{}, fmt.Errorf("saving upgrade record: %w", err)
		}
		e.cfg.Logger.Info("Rolling upgrade: step recorded",
			"phase", d.Record.Phase, "final", d.Record.Final, "step", d.Record.Step,
			"source", d.Record.Source, "destination", d.Record.Destination)
	}
	if d.Substatus != "" {
		e.env.SetStatus(ctx, d.Substatus, d.Partition)
	}
	if d.Blocked != "" {
		return Result{Blocked: d.Blocked}, nil
	}
	for _, a := range d.Actions {
		e.cfg.Logger.Info("Rolling upgrade: running action", "action", a.String())
		if err := e.Execute(ctx, snap, a); err != nil {
			return Result{}, fmt.Errorf("%s: %w", a, err)
		}
	}
	return Result{Progress: d.Record != nil || len(d.Actions) > 0, Done: d.Done, Wait: d.Wait}, nil
}

func (e *Engine) total() int {
	return e.cfg.Primaries*(1+e.cfg.ReplicasPerPrimary) + 1 + e.cfg.ReplicasPerPrimary
}

// noFailoverParam is the Redis setting that keeps a replica from taking its primary's shard over by itself when the
// primary is flagged as failing. A manual CLUSTER FAILOVER, which is how the engine hands a shard over, still works.
const noFailoverParam = "cluster-replica-no-failover"

// keepsPrimaryOnItsOwn reports whether the replicas of the upgrade must not take a shard over by themselves. A
// persistent cluster without replicas has no failover outside an upgrade: a primary that is killed or cut off comes
// back on its volume with every write that it acknowledged. During the upgrade the reserve pod is a replica of the
// shard that it receives, and Redis would promote it when the primary is isolated or killed; the old primary then
// rejoins as its replica and drops what it acknowledged meanwhile (redkey-robin#130). An ephemeral cluster loses the
// data of a lost primary anyway, and one with replicas has failover by design.
func (e *Engine) keepsPrimaryOnItsOwn() bool {
	return !e.cfg.Ephemeral && e.cfg.ReplicasPerPrimary == 0
}

// setNoFailover turns the setting on or off in the pod at addr, when the cluster is one that needs it.
func (e *Engine) setNoFailover(ctx context.Context, addr string, on bool) error {
	if !e.keepsPrimaryOnItsOwn() || addr == "" {
		return nil
	}
	value := "no"
	if on {
		value = "yes"
	}
	c := redis.NewClient(addr, e.cfg.Password)
	defer func() { _ = c.Close() }()
	return c.ConfigSet(ctx, noFailoverParam, value)
}

// syncNoFailover leaves the setting on in every reachable replica and off in every primary. The setting is not
// persistent, so a replica that was restarted has the default, and a pod that became a primary must not carry it:
// the replicas that a later change of the topology gives it would never take over a shard. A pod that cannot be
// reached is left to the next step.
func (e *Engine) syncNoFailover(ctx context.Context, snap Snapshot) {
	if !e.keepsPrimaryOnItsOwn() {
		return
	}
	for _, p := range snap.Pods {
		if !p.Reachable {
			continue
		}
		if err := e.setNoFailover(ctx, p.Addr, !p.Master); err != nil {
			e.cfg.Logger.Warn("Rolling upgrade: failed to set "+noFailoverParam+", continuing",
				"pod", p.Ordinal, "replica", !p.Master, "error", err)
		}
	}
}

func allPodsUp(inputs []PodInput, total int) bool {
	up := 0
	for _, in := range inputs {
		if in.Ordinal < total && in.Exists && in.Up && !in.Terminating && in.Addr != "" {
			up++
		}
	}
	return up == total
}

// inspectTimeout bounds how long Inspect waits for the state of a pod. A pod whose Redis does not answer is not
// reachable, and the step must not wait for it as long as the client's own timeouts and retries.
const inspectTimeout = 5 * time.Second

// Inspect builds the snapshot of the cluster from the Kubernetes view of its pods and each
// reachable pod's own Redis state.
func Inspect(ctx context.Context, primaries, replicasPerPrimary int, inputs []PodInput, password string) Snapshot {
	s := Snapshot{Primaries: primaries, ReplicasPerPrimary: replicasPerPrimary}
	s.Pods = make([]Pod, s.Total())
	for o := range s.Pods {
		s.Pods[o].Ordinal = o
	}
	for _, in := range inputs {
		if in.Ordinal < 0 || in.Ordinal >= len(s.Pods) {
			continue
		}
		p := &s.Pods[in.Ordinal]
		p.Exists, p.Up, p.Terminating = in.Exists, in.Up, in.Terminating
		p.Current, p.OOMKilled, p.Addr = in.Current, in.OOMKilled, in.Addr
		if !in.Exists || !in.Up || in.Terminating || in.Addr == "" {
			continue
		}
		c := redis.NewClient(in.Addr, password)
		inspectCtx, cancel := context.WithTimeout(ctx, inspectTimeout)
		st, err := c.GetSelfState(inspectCtx)
		cancel()
		_ = c.Close()
		if err != nil {
			continue
		}
		p.Reachable = true
		p.ID, p.Master, p.MasterID = st.ID, st.Master, st.MasterID
		p.Slots, p.Keys, p.LinkUp, p.Syncing, p.Persisting = st.Slots, st.Keys, st.LinkUp, st.Syncing, st.Persisting
		for _, n := range st.Nodes {
			if strings.Contains(n.Flags, "myself") {
				p.SlotRanges, p.ConfigEpoch = n.Slots, n.Epoch
			}
		}
	}
	return s
}

// Execute runs a single action against the pods of snap, after re-checking its guards.
func (e *Engine) Execute(ctx context.Context, snap Snapshot, a Action) error {
	switch a.Kind {
	case ActionAttach:
		return e.attach(ctx, snap, a)
	case ActionFailover:
		return e.failover(ctx, snap, a)
	case ActionRecycle:
		return e.recycle(ctx, snap, a)
	case ActionReset:
		return e.reset(ctx, snap, a)
	}
	return fmt.Errorf("unknown action kind %q", a.Kind)
}

func (e *Engine) selfState(ctx context.Context, snap Snapshot, ordinal int) (redis.SelfState, error) {
	addr := snap.Pods[ordinal].Addr
	if addr == "" {
		return redis.SelfState{}, fmt.Errorf("pod %d has no address", ordinal)
	}
	c := redis.NewClient(addr, e.cfg.Password)
	defer func() { _ = c.Close() }()
	st, err := c.GetSelfState(ctx)
	if err != nil {
		return st, fmt.Errorf("inspecting pod %d: %w", ordinal, err)
	}
	return st, nil
}

// attach makes the pod a replica of the target primary, meeting the target first when the pod
// does not know it yet.
func (e *Engine) attach(ctx context.Context, snap Snapshot, a Action) error {
	ts, err := e.selfState(ctx, snap, a.Target)
	if err != nil {
		return err
	}
	if !ts.Master || ts.Slots == 0 {
		return fmt.Errorf("pod %d no longer owns slots", a.Target)
	}
	ps, err := e.selfState(ctx, snap, a.Pod)
	if err != nil {
		return err
	}
	if ps.Master && (ps.Slots > 0 || ps.Keys > 0) {
		return fmt.Errorf("refusing to attach pod %d: it owns slots or holds keys", a.Pod)
	}
	if err := e.setNoFailover(ctx, snap.Pods[a.Pod].Addr, true); err != nil {
		return fmt.Errorf("keeping pod %d from taking the shard over by itself: %w", a.Pod, err)
	}
	if !ps.Master && ps.MasterID == ts.ID {
		return nil
	}
	c := redis.NewClient(snap.Pods[a.Pod].Addr, e.cfg.Password)
	defer func() { _ = c.Close() }()
	if !ps.Knows(ts.ID) {
		host, port, err := splitAddr(snap.Pods[a.Target].Addr)
		if err != nil {
			return err
		}
		if err := c.ClusterMeet(ctx, host, port); err != nil {
			return err
		}
		e.cfg.Logger.Info("Rolling upgrade: pod does not know the shard primary yet, met it",
			"pod", a.Pod, "primary", a.Target)
		return nil
	}
	return c.ClusterReplicate(ctx, ts.ID)
}

// failover promotes a synced replica with a coordinated CLUSTER FAILOVER and waits for it to own
// the shard's slots. A failover that does not complete in time is re-evaluated by the next step.
func (e *Engine) failover(ctx context.Context, snap Snapshot, a Action) error {
	ts, err := e.selfState(ctx, snap, a.Target)
	if err != nil {
		return err
	}
	ps, err := e.selfState(ctx, snap, a.Pod)
	if err != nil {
		return err
	}
	if !ts.Master || ts.Slots == 0 {
		return fmt.Errorf("pod %d no longer owns slots", a.Target)
	}
	if ps.Master || ps.MasterID != ts.ID || !ps.LinkUp || ps.Syncing {
		return fmt.Errorf("refusing to fail over to pod %d: it is not a synced replica of pod %d", a.Pod, a.Target)
	}
	if ps.Persisting {
		return fmt.Errorf("refusing to fail over to pod %d: it has not written the shard to its AOF yet", a.Pod)
	}
	// The primary that hands the shard over is a replica from the failover on.
	if err := e.setNoFailover(ctx, snap.Pods[a.Target].Addr, true); err != nil {
		return fmt.Errorf("keeping pod %d from taking the shard back by itself: %w", a.Target, err)
	}
	c := redis.NewClient(snap.Pods[a.Pod].Addr, e.cfg.Password)
	defer func() { _ = c.Close() }()
	if err := c.ClusterFailover(ctx); err != nil {
		return err
	}
	deadline := time.Now().Add(e.cfg.FailoverTimeout)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
		st, err := c.GetSelfState(ctx)
		if err == nil && st.Master && st.Slots > 0 {
			e.cfg.Logger.Info("Rolling upgrade: coordinated failover completed", "newPrimary", a.Pod, "previousPrimary", a.Target)
			return nil
		}
	}
	e.cfg.Logger.Warn("Rolling upgrade: coordinated failover not completed yet, it will be re-evaluated",
		"pod", a.Pod, "primary", a.Target, "timeout", e.cfg.FailoverTimeout)
	return nil
}

// guard re-checks, right before a destructive action, that the pod owns no slots and that the
// shard it belonged to is served by the owner with its protectors as linked replicas.
func (e *Engine) guard(ctx context.Context, snap Snapshot, a Action) (redis.SelfState, error) {
	ps, err := e.selfState(ctx, snap, a.Pod)
	if err != nil {
		return ps, err
	}
	if ps.Master && ps.Slots > 0 {
		return ps, fmt.Errorf("refusing to %s pod %d: it owns %d slots", strings.ToLower(string(a.Kind)), a.Pod, ps.Slots)
	}
	if a.Owner < 0 {
		return ps, nil
	}
	return ps, e.guardShard(ctx, snap, a)
}

// guardShard checks that the owner of the action serves the shard and that every protector is a synced replica of
// it.
func (e *Engine) guardShard(ctx context.Context, snap Snapshot, a Action) error {
	kind := strings.ToLower(string(a.Kind))
	if a.Owner == a.Pod {
		return fmt.Errorf("refusing to %s pod %d: it serves the shard", kind, a.Pod)
	}
	os, err := e.selfState(ctx, snap, a.Owner)
	if err != nil {
		return err
	}
	if !os.Master || os.Slots == 0 {
		return fmt.Errorf("refusing to %s pod %d: pod %d no longer serves the shard", kind, a.Pod, a.Owner)
	}
	if os.Persisting {
		return fmt.Errorf("refusing to %s pod %d: pod %d has not written the shard to its AOF yet", kind, a.Pod, a.Owner)
	}
	for _, x := range a.Protectors {
		if x == a.Pod {
			return fmt.Errorf("refusing to %s pod %d: it protects the shard", kind, a.Pod)
		}
		st, err := e.selfState(ctx, snap, x)
		if err != nil {
			return err
		}
		if st.Master || st.MasterID != os.ID || !st.LinkUp || st.Syncing {
			return fmt.Errorf("refusing to %s pod %d: pod %d is not a synced replica of pod %d yet", kind, a.Pod, x, a.Owner)
		}
		if st.Persisting {
			return fmt.Errorf("refusing to %s pod %d: pod %d has not written the shard to its AOF yet", kind, a.Pod, x)
		}
	}
	return nil
}

// recycle deletes the pod so it is recreated with the new template. A persistent pod is reset to a
// pristine empty primary and shut down first, so the recreated pod reloads neither stale keys nor a stale identity.
func (e *Engine) recycle(ctx context.Context, snap Snapshot, a Action) error {
	if !snap.Pods[a.Pod].Reachable {
		return e.recycleWithoutAnswer(ctx, snap, a)
	}
	ps, err := e.guard(ctx, snap, a)
	if err != nil {
		return err
	}
	if !e.cfg.Ephemeral {
		// Reset and shut down in one go: between a reset and the deletion the node would be an empty primary that
		// knows no other node and is still an endpoint of the Service (redkey-robin#169).
		c := redis.NewClient(snap.Pods[a.Pod].Addr, e.cfg.Password)
		incomplete, err := c.ResetToPristineAndShutdown(ctx)
		_ = c.Close()
		if err != nil {
			return err
		}
		if incomplete != nil {
			e.cfg.Logger.Warn("Rolling upgrade: the reset before the recycle may be incomplete; the recreated pod is "+
				"reset if it comes back with state", "pod", a.Pod, "error", incomplete)
		}
	}
	if err := e.deletePod(ctx, a.Pod); err != nil {
		return err
	}
	e.forgetEverywhere(ctx, snap, a.Pod, ps.ID)
	return nil
}

// deletePod deletes the pod and remembers that this step did.
func (e *Engine) deletePod(ctx context.Context, ordinal int) error {
	if err := e.env.DeletePod(ctx, ordinal); err != nil {
		return err
	}
	if e.deleted == nil {
		e.deleted = map[int]bool{}
	}
	e.deleted[ordinal] = true
	return nil
}

// recycleWithoutAnswer deletes a source of the step that does not answer (redkey-robin#146), which the planner only
// plans in an ephemeral cluster. The pod cannot say whether it owns slots, so the owner of the shard says it: the
// owner must serve the shard with its protectors as synced replicas, and must not see the node at the pod's address
// as a primary with slots. That node is then forgotten under the ID the owner knows it by.
func (e *Engine) recycleWithoutAnswer(ctx context.Context, snap Snapshot, a Action) error {
	if !e.cfg.Ephemeral || a.Owner < 0 {
		return fmt.Errorf("refusing to recycle pod %d: it does not answer", a.Pod)
	}
	if err := e.guardShard(ctx, snap, a); err != nil {
		return err
	}
	addr := snap.Pods[a.Pod].Addr
	if addr == "" {
		return fmt.Errorf("refusing to recycle pod %d: it has no address", a.Pod)
	}
	c := redis.NewClient(snap.Pods[a.Owner].Addr, e.cfg.Password)
	nodes, err := c.GetClusterNodes(ctx)
	_ = c.Close()
	if err != nil {
		return fmt.Errorf("refusing to recycle pod %d: reading the view of pod %d: %w", a.Pod, a.Owner, err)
	}
	id := ""
	for _, n := range nodes {
		if nodeAddr, _, _ := strings.Cut(n.Addr, "@"); nodeAddr != addr {
			continue
		}
		if strings.Contains(n.Flags, "master") && redis.OwnsSlots(n.Slots) {
			return fmt.Errorf("refusing to recycle pod %d: pod %d sees it as a primary with slots %s",
				a.Pod, a.Owner, n.Slots)
		}
		id = n.ID
	}
	e.cfg.Logger.Info("Rolling upgrade: recycling a pod that does not answer; the shard is served without it",
		"pod", a.Pod, "nodeID", id, "owner", a.Owner, "protectors", a.Protectors)
	if err := e.deletePod(ctx, a.Pod); err != nil {
		return err
	}
	e.forgetEverywhere(ctx, snap, a.Pod, id)
	return nil
}

// reset turns the pod into a pristine empty primary in place and makes the cluster forget its
// previous ID, so the next membership healing meets it under its new identity.
func (e *Engine) reset(ctx context.Context, snap Snapshot, a Action) error {
	ps, err := e.guard(ctx, snap, a)
	if err != nil {
		return err
	}
	c := redis.NewClient(snap.Pods[a.Pod].Addr, e.cfg.Password)
	newID, err := c.ResetToPristine(ctx)
	_ = c.Close()
	if err != nil {
		return err
	}
	e.cfg.Logger.Info("Rolling upgrade: pod reset to an empty primary", "pod", a.Pod, "oldID", ps.ID, "newID", newID)
	e.forgetEverywhere(ctx, snap, a.Pod, ps.ID)
	return nil
}

// forgetTimeout bounds each CLUSTER FORGET of forgetEverywhere: a pod that is gone does not refuse the connection, it
// drops it, and the client would wait for its dial timeouts, 15 s or more, for each one.
const forgetTimeout = 3 * time.Second

// forgetTargets are the pods that forgetEverywhere sends CLUSTER FORGET to: the reachable ones, but the pod that the
// node belonged to and the pods that the step has already deleted (the snapshot still shows them as reachable).
func forgetTargets(snap Snapshot, except int, deleted map[int]bool) []Pod {
	var out []Pod
	for _, p := range snap.Pods {
		if p.Ordinal != except && p.Reachable && !deleted[p.Ordinal] {
			out = append(out, p)
		}
	}
	return out
}

// forgetEverywhere makes every other reachable pod forget id (best effort).
func (e *Engine) forgetEverywhere(ctx context.Context, snap Snapshot, except int, id string) {
	if id == "" {
		return
	}
	for _, p := range forgetTargets(snap, except, e.deleted) {
		if ctx.Err() != nil {
			return
		}
		c := redis.NewClient(p.Addr, e.cfg.Password)
		opCtx, cancel := context.WithTimeout(ctx, forgetTimeout)
		err := c.ClusterForget(opCtx, id)
		cancel()
		_ = c.Close()
		// A pod that already forgot the node, or that replicates it, is not a failure, and neither is Robin stopping.
		if err != nil && !redis.IsUnknownNode(err) && !redis.IsForgetMyMaster(err) && ctx.Err() == nil {
			e.cfg.Logger.Warn("Rolling upgrade: failed to forget node, continuing", "from", p.Ordinal, "nodeID", id, "error", err)
		}
	}
}

func splitAddr(addr string) (string, int, error) {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return "", 0, fmt.Errorf("parsing address %q: %w", addr, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return "", 0, errors.Join(fmt.Errorf("parsing port of %q", addr), err)
	}
	return host, port, nil
}
