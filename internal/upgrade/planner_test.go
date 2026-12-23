// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package upgrade

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// The simulator models how Redis reacts to the planner's actions, so Plan can be driven end to end:
// a full sync takes one tick, a coordinated failover moves the shard and its replicas to the
// promoted pod, a deleted pod comes back one tick later running the new template, and Redis
// promotes a synced replica when a primary dies. After every tick it checks that each shard still
// has at least one copy of its data.

type simPod struct {
	ordinal  int
	exists   bool
	current  bool
	id       string
	master   bool
	masterID string
	shard    int // shard owned (slots), -1 when none
	data     int // shard whose data the pod holds, -1 when none
	syncing  bool
	syncLeft int
	// disk is the shard whose data a persistent pod would load if it restarted now. After a full sync it
	// keeps the previous data until the AOF rewrite that follows the sync finishes (persisting).
	disk        int
	persisting  bool
	persistLeft int
	oom         bool
	hung        bool // Ready, but Redis does not answer
}

type sim struct {
	t           *testing.T
	p, r        int
	ephemeral   bool
	pods        []*simPod
	nextID      int
	rec         *Record
	failovers   int
	disruptions int
	steps       []string
	shards      int
}

const simConfig, simUID = "cfg-2", "uid-2"

// newSim builds a cluster where shard i is served by pods layout[i] (owner first) and every extra
// pod is a fresh empty primary running the new template. Regular pods run the previous template.
func newSim(t *testing.T, p, r int, ephemeral bool, layout [][]int) *sim {
	s := &sim{t: t, p: p, r: r, ephemeral: ephemeral, shards: len(layout)}
	total := p*(1+r) + 1 + r
	for o := range total {
		s.pods = append(s.pods, &simPod{ordinal: o, exists: true, current: o >= p*(1+r), shard: -1, data: -1, disk: -1,
			master: true})
		s.pods[o].id = s.newID()
	}
	for sh, members := range layout {
		owner := s.pods[members[0]]
		owner.shard, owner.data, owner.disk = sh, sh, sh
		for _, m := range members[1:] {
			rp := s.pods[m]
			rp.master, rp.masterID, rp.data, rp.disk = false, owner.id, sh, sh
		}
	}
	return s
}

// canonical returns the canonical layout: primary i on ordinal i, its replicas on P+i*R+j.
func canonical(p, r int) [][]int {
	out := make([][]int, 0, p)
	for i := range p {
		m := make([]int, 0, 1+r)
		m = append(m, i)
		for j := range r {
			m = append(m, p+i*r+j)
		}
		out = append(out, m)
	}
	return out
}

func (s *sim) newID() string {
	s.nextID++
	return fmt.Sprintf("id-%03d", s.nextID)
}

func (s *sim) byID(id string) *simPod {
	for _, p := range s.pods {
		if p.id == id && p.exists {
			return p
		}
	}
	return nil
}

func (s *sim) snapshot() Snapshot {
	snap := Snapshot{Primaries: s.p, ReplicasPerPrimary: s.r, Ephemeral: s.ephemeral}
	for _, p := range s.pods {
		pod := Pod{Ordinal: p.ordinal, Exists: p.exists, Ready: p.exists, Current: p.current, OOMKilled: p.oom,
			Addr: fmt.Sprintf("pod-%d:6379", p.ordinal), Reachable: p.exists && !p.hung}
		if pod.Reachable {
			pod.ID, pod.Master, pod.MasterID = p.id, p.master, p.masterID
			if p.shard >= 0 {
				pod.Slots = 100
				pod.SlotRanges = fmt.Sprintf("%d-%d", p.shard*100, p.shard*100+99)
			}
			if p.data >= 0 {
				pod.Keys = 10
			}
			if !p.master {
				m := s.byID(p.masterID)
				pod.LinkUp = m != nil && !m.hung && !p.syncing
				pod.Syncing = p.syncing
			}
			pod.Persisting = p.persisting
		}
		snap.Pods = append(snap.Pods, pod)
	}
	return snap
}

// recreate models a pod deleted and recreated by the StatefulSet with the new template.
func (s *sim) recreate(p *simPod, keepState bool) {
	p.current, p.hung = true, false
	if keepState {
		return
	}
	p.id, p.master, p.masterID, p.shard, p.data, p.disk, p.syncing = s.newID(), true, "", -1, -1, -1, false
	p.persisting = false
}

// kill deletes a pod outside the planner (node drain, crash). An ephemeral pod comes back empty; a
// persistent pod keeps its identity and data. Redis promotes a synced replica of a dead primary.
func (s *sim) kill(ordinal int) {
	s.disruptions++
	p := s.pods[ordinal]
	if p.shard >= 0 {
		s.autoFailover(p)
	}
	if s.ephemeral {
		s.recreate(p, false)
		return
	}
	p.current, p.hung = true, false
	s.restartFromDisk(p)
	if p.shard < 0 && p.master && p.data >= 0 {
		// A persistent primary that lost its slots to a promoted replica rejoins as its replica.
		if np := s.ownerOf(p.data); np != nil {
			p.master, p.masterID = false, np.id
		}
	}
}

// crash restarts the Redis of a persistent pod in place, before the cluster flags it as failed: the pod keeps its
// identity and role, slots included, and loads what it has on disk. The replicas of a primary that comes back
// resynchronize from it, so they end up with the data it loaded.
func (s *sim) crash(ordinal int) {
	s.disruptions++
	p := s.pods[ordinal]
	s.restartFromDisk(p)
	if !p.master {
		return
	}
	for _, q := range s.pods {
		if q.exists && !q.master && q.masterID == p.id {
			q.syncing, q.syncLeft = true, 2
		}
	}
}

// restartFromDisk models what a persistent pod loads when its Redis starts again: the data on its disk. A pod
// that was rewriting its AOF after a full sync loses the data of that sync, and a replica resynchronizes.
func (s *sim) restartFromDisk(p *simPod) {
	if p.data != p.disk {
		p.data = p.disk
		if !p.master {
			p.syncing, p.syncLeft = true, 2
		}
	}
	p.persisting, p.persistLeft = false, 0
}

func (s *sim) ownerOf(shard int) *simPod {
	for _, p := range s.pods {
		if p.exists && p.shard == shard {
			return p
		}
	}
	return nil
}

func (s *sim) autoFailover(dead *simPod) {
	for _, p := range s.pods {
		if p.exists && p != dead && !p.master && p.masterID == dead.id && !p.syncing && p.data == dead.shard {
			s.promote(p, dead)
			return
		}
	}
	s.t.Fatalf("shard %d lost: pod %d died without a synced replica", dead.shard, dead.ordinal)
}

// promote moves the shard of old to p and makes old's replicas (and old) follow p.
func (s *sim) promote(p, old *simPod) {
	oldID := old.id
	p.master, p.masterID, p.shard = true, "", old.shard
	old.shard = -1
	for _, q := range s.pods {
		if q.exists && q != p && !q.master && q.masterID == oldID {
			q.masterID = p.id
		}
	}
	old.master, old.masterID = false, p.id
}

func (s *sim) apply(a Action) {
	s.t.Helper()
	p := s.pods[a.Pod]
	switch a.Kind {
	case ActionAttach:
		target := s.pods[a.Target]
		if target.shard < 0 || (p.master && (p.shard >= 0 || p.data >= 0)) {
			s.t.Fatalf("invalid %s", a)
		}
		p.master, p.masterID, p.syncing, p.syncLeft, p.data = false, target.id, true, 2, -1
		p.persisting = false
	case ActionFailover:
		target := s.pods[a.Target]
		if p.master || p.masterID != target.id || p.syncing || p.persisting || target.shard < 0 {
			s.t.Fatalf("invalid %s", a)
		}
		s.promote(p, target)
		s.failovers++
	case ActionRecycle, ActionReset:
		s.checkGuard(a)
		if a.Kind == ActionReset {
			p.id, p.master, p.masterID, p.shard, p.data, p.disk, p.syncing = s.newID(), true, "", -1, -1, -1, false
			p.persisting = false
			return
		}
		p.exists = false
	default:
		s.t.Fatalf("unknown action %s", a)
	}
}

// checkGuard mirrors the executor's guard: never touch a slot owner, and the protected shard must
// be served by its owner with every protector as a synced replica.
func (s *sim) checkGuard(a Action) {
	s.t.Helper()
	p := s.pods[a.Pod]
	if p.shard >= 0 {
		s.t.Fatalf("%s on a slot owner", a)
	}
	if a.Owner < 0 {
		if !p.master && s.byID(p.masterID) != nil && s.byID(p.masterID).shard >= 0 {
			s.t.Fatalf("%s without protection on a replica of shard %d", a, s.byID(p.masterID).shard)
		}
		return
	}
	owner := s.pods[a.Owner]
	if owner.shard < 0 {
		s.t.Fatalf("%s: owner %d serves no shard", a, a.Owner)
	}
	if owner.persisting {
		s.t.Fatalf("%s: owner %d has not written the shard to its AOF", a, a.Owner)
	}
	for _, x := range a.Protectors {
		q := s.pods[x]
		if q.master || q.masterID != owner.id || q.syncing || q.persisting {
			s.t.Fatalf("%s: protector %d is not a synced replica of %d", a, x, a.Owner)
		}
	}
	if len(a.Protectors) != s.r {
		s.t.Fatalf("%s: %d protectors, want %d", a, len(a.Protectors), s.r)
	}
}

// tick finishes syncs, then the AOF rewrites that follow them in a persistent cluster, and brings recreated pods
// back. The rewrite lasts two ticks, so a failover planned right after the sync would happen before it ends.
func (s *sim) tick() {
	for _, p := range s.pods {
		if !p.exists {
			p.exists = true
			s.recreate(p, false)
			continue
		}
		if p.persisting {
			if p.persistLeft--; p.persistLeft <= 0 {
				p.persisting, p.disk = false, p.data
			}
		}
		if p.syncing {
			if m := s.byID(p.masterID); m != nil && m.shard >= 0 {
				if p.syncLeft--; p.syncLeft <= 0 {
					p.syncing, p.data = false, m.data
					if s.ephemeral {
						p.disk = p.data
					} else {
						p.persisting, p.persistLeft = true, 2
					}
				}
			}
		}
	}
	s.checkData()
}

func (s *sim) checkData() {
	s.t.Helper()
	for sh := range s.shards {
		owners := 0
		copies := 0
		for _, p := range s.pods {
			if !p.exists {
				continue
			}
			if p.shard == sh {
				owners++
			}
			if p.data == sh && (p.shard == sh || (!p.master && !p.syncing)) {
				copies++
			}
		}
		if owners != 1 || copies == 0 {
			s.t.Fatalf("shard %d: %d owners, %d copies\n%s", sh, owners, copies, s.dump())
		}
	}
}

func (s *sim) dump() string {
	var b strings.Builder
	for _, p := range s.pods {
		fmt.Fprintf(&b, "pod %d exists=%v current=%v id=%s master=%v masterID=%s shard=%d data=%d disk=%d syncing=%v "+
			"persisting=%v\n", p.ordinal, p.exists, p.current, p.id, p.master, p.masterID, p.shard, p.data, p.disk,
			p.syncing, p.persisting)
	}
	return b.String()
}

// step plans once, persists the record and applies the actions. It returns the decision.
func (s *sim) step() Decision {
	s.t.Helper()
	d := Plan(Input{Snapshot: s.snapshot(), Record: s.rec, Config: simConfig, ConfigUID: simUID})
	if d.Blocked != "" {
		s.t.Fatalf("blocked: %s\n%s", d.Blocked, s.dump())
	}
	if d.Record != nil {
		s.rec = d.Record
		s.steps = append(s.steps, fmt.Sprintf("%s final=%v step=%d %v->%v", d.Record.Phase, d.Record.Final,
			d.Record.Step, d.Record.Source, d.Record.Destination))
	}
	for _, a := range d.Actions {
		s.apply(a)
	}
	s.tick()
	return d
}

// run drives the upgrade to completion, calling hook before every step.
func (s *sim) run(hook func(iteration int, rec *Record)) {
	s.t.Helper()
	for i := range 500 {
		if hook != nil {
			hook(i, s.rec)
		}
		if d := s.step(); d.Done {
			s.checkFinal()
			return
		}
	}
	s.t.Fatalf("upgrade did not finish\nsteps: %v\n%s", s.steps, s.dump())
}

// checkFinal asserts the target layout: every regular pod runs the new template, P shards on regular
// pods each with R synced replicas among the regular pods, and no extra pod owns slots or is followed
// by a regular pod, so the scale-down can delete them as they are (redkey-robin#154).
func (s *sim) checkFinal() {
	s.t.Helper()
	regular := s.p * (1 + s.r)
	for _, p := range s.pods {
		if !p.current {
			s.t.Fatalf("pod %d still runs the previous template\n%s", p.ordinal, s.dump())
		}
		if p.ordinal >= regular && p.shard >= 0 {
			s.t.Fatalf("extra pod %d still owns a shard\n%s", p.ordinal, s.dump())
		}
		if p.ordinal < regular && !p.master {
			if m := s.byID(p.masterID); m != nil && m.ordinal >= regular {
				s.t.Fatalf("regular pod %d still follows extra pod %d\n%s", p.ordinal, m.ordinal, s.dump())
			}
		}
	}
	for sh := range s.shards {
		owner := s.ownerOf(sh)
		if owner == nil || owner.ordinal >= regular {
			s.t.Fatalf("shard %d not served by a regular pod\n%s", sh, s.dump())
		}
		replicas := 0
		for _, p := range s.pods {
			if !p.master && p.masterID == owner.id && !p.syncing && p.ordinal < regular {
				replicas++
			}
		}
		if replicas != s.r {
			s.t.Fatalf("shard %d has %d replicas, want %d\n%s", sh, replicas, s.r, s.dump())
		}
	}
}

func TestPlanCanonicalLayout(t *testing.T) {
	for _, p := range []int{1, 3} {
		for _, ephemeral := range []bool{true, false} {
			for _, r := range []int{0, 1, 2} {
				t.Run(fmt.Sprintf("P=%d/ephemeral=%v/R=%d", p, ephemeral, r), func(t *testing.T) {
					s := newSim(t, p, r, ephemeral, canonical(p, r))
					s.run(nil)
					if s.failovers != p+1 {
						t.Fatalf("failovers = %d, want %d (one per shard plus the extra pods)", s.failovers, p+1)
					}
					var transfers []string
					for _, st := range s.steps {
						if strings.HasPrefix(st, "Transfer") {
							transfers = append(transfers, st)
						}
					}
					if !slices.Equal(transfers, canonicalTransfers(p, r)) {
						t.Fatalf("transfers:\n%v\nwant:\n%v", strings.Join(transfers, "\n"),
							strings.Join(canonicalTransfers(p, r), "\n"))
					}
				})
			}
		}
	}
}

// canonicalTransfers lists the transfers expected on a canonical layout: shards P-1..0, each to the
// pods freed by the previous one (the extra pods first), then the extra pods to the pods of shard 0.
func canonicalTransfers(p, r int) []string {
	extra := p * (1 + r)
	want := make([]string, 0, p+1)
	dest := seq(extra, 1+r)
	for i := p - 1; i >= 0; i-- {
		want = append(want, fmt.Sprintf("Transfer final=false step=%d %v->%v", i, members(i, p, r), dest))
		dest = members(i, p, r)
	}
	return append(want, fmt.Sprintf("Transfer final=true step=0 %v->%v", seq(extra, 1+r), members(0, p, r)))
}

func members(i, p, r int) []int {
	m := make([]int, 0, 1+r)
	m = append(m, i)
	for j := range r {
		m = append(m, p+i*r+j)
	}
	return m
}

func seq(start, n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = start + i
	}
	return out
}

func TestPlanNonCanonicalLayouts(t *testing.T) {
	cases := []struct {
		name   string
		p, r   int
		layout [][]int
	}{
		{"failover swapped shard 0", 3, 1, [][]int{{3, 0}, {1, 4}, {2, 5}}},
		{"every shard swapped", 3, 1, [][]int{{3, 0}, {4, 1}, {5, 2}}},
		{"scaled up: new primary on pod 6", 4, 1, [][]int{{0, 3}, {1, 4}, {2, 5}, {6, 7}}},
		{"R=2 failover to first and second replica", 3, 2, [][]int{{3, 0, 4}, {1, 5, 6}, {8, 2, 7}}},
		{"replicas crossed between shards", 3, 1, [][]int{{0, 4}, {1, 3}, {2, 5}}},
	}
	for _, tc := range cases {
		for _, ephemeral := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/ephemeral=%v", tc.name, ephemeral), func(t *testing.T) {
				s := newSim(t, tc.p, tc.r, ephemeral, tc.layout)
				s.run(nil)
				if s.failovers != tc.p+1 {
					t.Fatalf("failovers = %d, want %d", s.failovers, tc.p+1)
				}
			})
		}
	}
}

type hook func(s *sim, i int, rec *Record)

// once runs fn the first time cond holds.
func once(cond func(s *sim, rec *Record) bool, fn func(s *sim, rec *Record)) hook {
	done := false
	return func(s *sim, _ int, rec *Record) {
		if !done && cond(s, rec) {
			done = true
			fn(s, rec)
		}
	}
}

// syncing holds while a destination pod of a regular step is still syncing.
func syncing(s *sim, rec *Record) bool {
	if rec == nil || rec.Final || rec.Phase != PhaseTransfer {
		return false
	}
	for _, x := range rec.Destination {
		if s.pods[x].syncing {
			return true
		}
	}
	return false
}

// recycling holds while the source pods of a regular step are freed.
func recycling(_ *sim, rec *Record) bool {
	return rec != nil && rec.Phase == PhaseRecycle && !rec.Final
}
func sourceOwner(s *sim, rec *Record) int {
	for _, x := range rec.Source {
		if s.pods[x].shard >= 0 {
			return x
		}
	}
	return -1
}
func destOwner(s *sim, rec *Record) int {
	for _, x := range rec.Destination {
		if s.pods[x].shard >= 0 {
			return x
		}
	}
	return -1
}

type disruptionCase struct {
	name string
	r    int
	hook func() hook
}

func runDisruptions(t *testing.T, cases []disruptionCase) {
	for _, tc := range cases {
		for _, ephemeral := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/ephemeral=%v", tc.name, ephemeral), func(t *testing.T) {
				s := newSim(t, 3, tc.r, ephemeral, canonical(3, tc.r))
				h := tc.hook()
				s.run(func(i int, rec *Record) { h(s, i, rec) })
				if s.disruptions == 0 {
					t.Fatal("the disruption was never injected")
				}
			})
		}
	}
}

func TestPlanDisruptionsDuringTransfer(t *testing.T) {
	runDisruptions(t, []disruptionCase{
		{"source primary dies while the reserve syncs", 1, func() hook {
			return once(syncing, func(s *sim, rec *Record) {
				s.kill(sourceOwner(s, rec))
			})
		}},
		{"new primary dies right after the failover", 1, func() hook {
			return once(recycling, func(s *sim, rec *Record) {
				s.kill(destOwner(s, rec))
			})
		}},
		{"R=2 new primary dies right after the failover", 2, func() hook {
			return once(recycling, func(s *sim, rec *Record) {
				s.kill(destOwner(s, rec))
			})
		}},
		{"destination replica recreated while syncing", 1, func() hook {
			return once(syncing, func(s *sim, rec *Record) {
				for _, x := range rec.Destination {
					if s.pods[x].syncing {
						s.kill(x)
						return
					}
				}
			})
		}},
	})
}

// The Redis of the pod that has just taken a shard over crashes and restarts in place, faster than the cluster can
// flag it as failed, as in chaos run 50564347445 (redkey-robin#187): it keeps the slots and loads its AOF. The
// failover must have waited for the AOF rewrite that follows the full sync, or the pod comes back with the data from
// before the sync and its replicas, the previous primary among them, resynchronize from it.
func TestPlanNewPrimaryCrashRightAfterTheFailoverKeepsTheShard(t *testing.T) {
	for _, r := range []int{0, 1} {
		t.Run(fmt.Sprintf("R=%d", r), func(t *testing.T) {
			s := newSim(t, 3, r, false, canonical(3, r))
			crashed := map[int]bool{}
			s.run(func(_ int, rec *Record) {
				// Right after the failover: a destination pod owns the shard, before the step moves on to the recycle.
				if rec == nil || rec.Phase == PhaseDone {
					return
				}
				key := rec.Step
				if rec.Final {
					key = -1
				}
				if x := destOwner(s, rec); x >= 0 && !crashed[key] {
					crashed[key] = true
					s.crash(x)
				}
			})
			if !crashed[-1] || len(crashed) != 4 {
				t.Fatalf("the crash was injected after %d failovers, want 4 (the final one included)", len(crashed))
			}
		})
	}
}

func TestPlanWaitsForTheAOFOfTheDestinationBeforeTheFailover(t *testing.T) {
	s := newSim(t, 3, 1, false, canonical(3, 1))
	s.run(func(_ int, rec *Record) {
		if rec == nil || rec.Phase != PhaseTransfer {
			return
		}
		for _, x := range rec.Destination {
			if !s.pods[x].persisting {
				continue
			}
			d := Plan(Input{Snapshot: s.snapshot(), Record: rec, Config: simConfig, ConfigUID: simUID})
			if len(d.Actions) > 0 || !strings.Contains(d.Wait, "AOF") {
				t.Fatalf("pod %d is still writing its AOF, want a wait, got %s", x, describe(d))
			}
		}
	})
}

func TestPlanDisruptionsOutsideTransfer(t *testing.T) {
	runDisruptions(t, []disruptionCase{
		{"pending shard replica and then its primary recreated before their turn", 1, func() hook {
			replicaKilled, primaryKilled := false, false
			return func(s *sim, _ int, rec *Record) {
				switch {
				case !replicaKilled && rec != nil && rec.Step == 1:
					replicaKilled = true
					s.kill(3)
				case replicaKilled && !primaryKilled && s.pods[3].data == 0 && !s.pods[3].syncing && !s.pods[3].master:
					primaryKilled = true
					s.kill(0)
				}
			}
		}},
		{"pending shard primary recreated before its turn", 1, func() hook {
			return once(func(s *sim, rec *Record) bool {
				return rec != nil && rec.Step == 1
			}, func(s *sim, _ *Record) {
				s.kill(0)
			})
		}},
		{"extra replica recreated while serving a shard", 1, func() hook {
			return once(func(s *sim, rec *Record) bool {
				return rec != nil && rec.Step == 1
			}, func(s *sim, _ *Record) {
				s.kill(7)
			})
		}},
		{"upgraded shard fails over", 1, func() hook {
			return once(func(s *sim, rec *Record) bool {
				return rec != nil && rec.Step == 0 && rec.Phase == PhaseTransfer
			}, func(s *sim, _ *Record) {
				// The shard moved to pods {2,5} in the second step; promote its replica.
				owner := s.pods[2]
				for _, p := range s.pods {
					if !p.master && p.masterID == owner.id {
						s.disruptions++
						s.promote(p, owner)
						return
					}
				}
			})
		}},
	})
}

func TestPlanResumesFromEveryPersistedStep(t *testing.T) {
	// Robin keeps no state between steps: restarting it is replanning from the same record and
	// topology, so a decision must not depend on how the planner got there. Replanning twice from
	// the same state must give the same decision.
	s := newSim(t, 3, 1, false, [][]int{{3, 0}, {1, 4}, {2, 5}})
	for range 500 {
		snap := s.snapshot()
		d1 := Plan(Input{Snapshot: snap, Record: s.rec, Config: simConfig, ConfigUID: simUID})
		d2 := Plan(Input{Snapshot: snap, Record: s.rec, Config: simConfig, ConfigUID: simUID})
		if describe(d1) != describe(d2) {
			t.Fatalf("non-deterministic decision:\n%v\n%v", describe(d1), describe(d2))
		}
		if d := s.step(); d.Done {
			s.checkFinal()
			return
		}
	}
	t.Fatal("upgrade did not finish")
}

func describe(d Decision) string {
	rec := "<nil>"
	if d.Record != nil {
		rec = fmt.Sprintf("%+v", *d.Record)
	}
	return fmt.Sprintf("record=%s actions=%v substatus=%s partition=%d wait=%q blocked=%q done=%v",
		rec, d.Actions, d.Substatus, d.Partition, d.Wait, d.Blocked, d.Done)
}

func TestPlanRecordOfAnotherConfigIsIgnored(t *testing.T) {
	s := newSim(t, 3, 1, true, canonical(3, 1))
	stale := &Record{Version: RecordVersion, Config: "cfg-1", ConfigUID: "uid-1", Phase: PhaseRecycle,
		Source: []int{0, 3}, Destination: []int{6, 7}}
	d := Plan(Input{Snapshot: s.snapshot(), Record: stale, Config: simConfig, ConfigUID: simUID})
	if d.Record == nil || d.Record.Config != simConfig || !slices.Equal(d.Record.Source, []int{2, 5}) {
		t.Fatalf("expected a fresh first step, got %+v", d)
	}
}

func TestPlanBlocksWhenRecordLostDuringTransfer(t *testing.T) {
	s := newSim(t, 3, 1, true, canonical(3, 1))
	// Run until the reserve is attached to the first shard, then lose the record.
	for s.rec == nil || s.rec.Phase != PhaseTransfer || s.pods[6].master {
		s.step()
	}
	d := Plan(Input{Snapshot: s.snapshot(), Config: simConfig, ConfigUID: simUID})
	if d.Blocked == "" || len(d.Actions) > 0 {
		t.Fatalf("expected the planner to stop, got %+v", d)
	}
}

func TestPlanResumesWhenRecordLostBetweenSteps(t *testing.T) {
	s := newSim(t, 3, 1, true, canonical(3, 1))
	// Run until the first shard's previous pods are recycled and clean, then lose the record.
	for s.rec == nil || s.rec.Step != 1 {
		s.step()
	}
	s.rec = nil
	s.run(nil)
}

func TestPlanWaitsForNotReadyPods(t *testing.T) {
	s := newSim(t, 3, 1, true, canonical(3, 1))
	s.pods[4].exists = false
	d := Plan(Input{Snapshot: s.snapshot(), Config: simConfig, ConfigUID: simUID})
	if d.Wait == "" || d.Record != nil || len(d.Actions) > 0 {
		t.Fatalf("expected a wait, got %+v", d)
	}
}

// failedOver holds right after the coordinated failover of a regular step, before the step is recorded as recycling.
func failedOver(s *sim, rec *Record) bool {
	return rec != nil && !rec.Final && rec.Phase == PhaseTransfer && destOwner(s, rec) >= 0
}

// hangSources hangs every source of the step that is not a destination.
func hangSources(s *sim, rec *Record) {
	for _, x := range rec.Source {
		if !slices.Contains(rec.Destination, x) {
			s.pods[x].hung = true
		}
	}
}

// A source of the step whose Redis hangs once the shard is on the destination is recycled without waiting for it
// in an ephemeral cluster (redkey-robin#146): deleting it is what the step does next.
func TestPlanRecyclesAHungSourceOfAnEphemeralCluster(t *testing.T) {
	for _, tc := range []struct {
		name string
		r    int
		when func(s *sim, rec *Record) bool
	}{
		{"after the failover", 1, failedOver},
		{"while recycling", 1, recycling},
		{"R=2 after the failover", 2, failedOver},
		{"R=0 after the failover", 0, failedOver},
		// Redis can leave the replicas of the old primary following it after a coordinated failover: the step
		// attaches them to the new owner before it recycles the old one, although the old one does not answer.
		{"a destination replica still following the old primary", 1, func(s *sim, rec *Record) bool {
			if !failedOver(s, rec) {
				return false
			}
			old := s.pods[slices.Min(rec.Source)]
			for _, x := range rec.Destination {
				if p := s.pods[x]; !p.master {
					p.masterID = old.id
				}
			}
			return true
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSim(t, 3, tc.r, true, canonical(3, tc.r))
			var hung []int
			h := once(tc.when, func(s *sim, rec *Record) {
				hangSources(s, rec)
				for _, x := range rec.Source {
					if s.pods[x].hung {
						hung = append(hung, x)
					}
				}
			})
			waits := 0
			for i := range 500 {
				h(s, i, s.rec)
				d := s.step()
				if strings.Contains(d.Wait, "is not reachable") {
					waits++
				}
				if d.Done {
					s.checkFinal()
					break
				}
			}
			if len(hung) == 0 {
				t.Fatal("no source was hung")
			}
			if waits > 0 {
				t.Errorf("the planner waited %d times for an unreachable pod\nsteps: %v", waits, s.steps)
			}
			for _, x := range hung {
				if s.pods[x].hung {
					t.Errorf("pod %d is still hung: it was not recycled", x)
				}
			}
		})
	}
}

// A persistent pod keeps on its volume an identity and data that only a reset clears, so a hung source is waited for
// until its Redis answers again (the liveness probe restarts it in place).
func TestPlanWaitsForAHungSourceOfAPersistentCluster(t *testing.T) {
	s := newSim(t, 3, 1, false, canonical(3, 1))
	var hung []int
	for range 500 {
		if failedOver(s, s.rec) {
			hangSources(s, s.rec)
			for _, x := range s.rec.Source {
				if s.pods[x].hung {
					hung = append(hung, x)
				}
			}
			break
		}
		s.step()
	}
	if len(hung) == 0 {
		t.Fatal("the failover never happened")
	}
	for range 3 {
		if d := s.step(); !strings.Contains(d.Wait, fmt.Sprintf("pod %d is not reachable", hung[0])) || len(d.Actions) > 0 {
			t.Fatalf("expected a wait for pod %d, got %+v", hung[0], d)
		}
	}
	for _, x := range hung {
		s.pods[x].hung = false
	}
	s.run(nil)
}

// A hung pod that the step still needs, or that is not a source of the step, is waited for in an ephemeral cluster
// too.
func TestPlanWaitsForAHungPodThatIsNotASpentSource(t *testing.T) {
	for _, tc := range []struct {
		name string
		when func(s *sim, rec *Record) bool
		pick func(s *sim, rec *Record) int
	}{
		{"the source primary while the reserve syncs", syncing, sourceOwner},
		{"the new primary after the failover", failedOver, destOwner},
		{"a destination replica after the failover", failedOver, func(s *sim, rec *Record) int {
			for _, x := range rec.Destination {
				if x != destOwner(s, rec) {
					return x
				}
			}
			return -1
		}},
		{"a pod outside the step after the failover", failedOver, func(s *sim, rec *Record) int {
			for _, p := range s.pods {
				if !slices.Contains(rec.Source, p.ordinal) && !slices.Contains(rec.Destination, p.ordinal) {
					return p.ordinal
				}
			}
			return -1
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSim(t, 3, 1, true, canonical(3, 1))
			x := -1
			for range 500 {
				if tc.when(s, s.rec) {
					x = tc.pick(s, s.rec)
					break
				}
				s.step()
			}
			if x < 0 {
				t.Fatal("the condition never held")
			}
			s.pods[x].hung = true
			d := Plan(Input{Snapshot: s.snapshot(), Record: s.rec, Config: simConfig, ConfigUID: simUID})
			if !strings.Contains(d.Wait, fmt.Sprintf("pod %d is not reachable", x)) || len(d.Actions) > 0 || d.Record != nil {
				t.Fatalf("expected a wait for pod %d, got %+v", x, d)
			}
		})
	}
}

// claimSlots makes pod x claim slots in its own view, with the given config epoch, as a pod on one side of a
// partition does.
func claimSlots(snap *Snapshot, x int, ranges string, epoch int) {
	pod := &snap.Pods[x]
	pod.Master, pod.MasterID, pod.Slots, pod.SlotRanges, pod.ConfigEpoch = true, "", 100, ranges, epoch
}

// During a partition of the primary of the step Redis promotes its replica while the isolated primary still claims
// the slots: two pods of the step claim the same shard until the cluster agrees, which it does by itself
// (redkey-robin#152). That is a wait, in the transfer and in the recycle phase, and not a block.
func TestPlanWaitsWhileTwoPodsOfTheStepClaimTheSameShard(t *testing.T) {
	for _, phase := range []func(s *sim, rec *Record) bool{syncing, recycling} {
		s := newSim(t, 3, 1, true, canonical(3, 1))
		for range 500 {
			if phase(s, s.rec) {
				break
			}
			s.step()
		}
		rec := s.rec
		snap := s.snapshot()
		// The other side of the partition: a pod of the step that owns no slots claims those of the shard.
		claimant, holder := -1, -1
		for _, x := range append(slices.Clone(rec.Source), rec.Destination...) {
			switch {
			case snap.Pods[x].Slots > 0:
				holder = x
			case claimant < 0:
				claimant = x
			}
		}
		if holder < 0 || claimant < 0 {
			t.Fatalf("phase %s: no owner or no other pod in the step %v -> %v", rec.Phase, rec.Source, rec.Destination)
		}
		claimSlots(&snap, claimant, snap.Pods[holder].SlotRanges, snap.Pods[holder].ConfigEpoch+1)

		d := Plan(Input{Snapshot: snap, Record: rec, Config: simConfig, ConfigUID: simUID})
		if d.Blocked != "" || len(d.Actions) > 0 || d.Record != nil {
			t.Fatalf("phase %s: expected a wait, got %+v", rec.Phase, d)
		}
		if want := fmt.Sprintf("waiting for the cluster to agree on pod %d", claimant); !strings.Contains(d.Wait, want) {
			t.Errorf("phase %s: wait %q does not name the pod with the highest epoch (%s)", rec.Phase, d.Wait, want)
		}
	}
}

// Two pods of the step that own different slots are not one shard, and nothing will make them one: a block.
func TestPlanBlocksWhenTwoPodsOfTheStepOwnDifferentSlots(t *testing.T) {
	s := newSim(t, 3, 1, true, canonical(3, 1))
	for range 500 {
		if syncing(s, s.rec) {
			break
		}
		s.step()
	}
	snap := s.snapshot()
	claimSlots(&snap, slices.Min(s.rec.Destination), "16000-16100", 9)

	d := Plan(Input{Snapshot: snap, Record: s.rec, Config: simConfig, ConfigUID: simUID})
	if !strings.Contains(d.Blocked, "own different slots") || d.Wait != "" {
		t.Fatalf("expected a block, got %+v", d)
	}
}

func TestExpandSlots(t *testing.T) {
	got := expandSlots("0-2 7 [9->-abc] [10-<-def] x-3 11-12")
	if want := []int{0, 1, 2, 7, 11, 12}; !slices.Equal(got, want) {
		t.Errorf("expandSlots = %v, want %v", got, want)
	}
}

// The final step hands the shard on the extra pods back to regular pods, and the extra pods are left as replicas for the
// scale-down to delete: a reset made one an empty primary that knows nothing while it was still an endpoint of the
// Service, and a client that refreshed its slot map from it failed with CLUSTERDOWN (redkey-robin#154).
func TestPlanDoesNotResetTheExtraPodsInTheFinalStep(t *testing.T) {
	for _, r := range []int{0, 1, 2} {
		s := newSim(t, 3, r, true, canonical(3, r))
		for range 500 {
			d := s.step()
			for _, a := range d.Actions {
				if s.rec != nil && s.rec.Final && s.snapshot().IsExtra(a.Pod) && a.Kind == ActionReset {
					t.Fatalf("R=%d: the final step reset extra pod %d", r, a.Pod)
				}
			}
			if d.Done {
				break
			}
		}
		if s.rec == nil || s.rec.Phase != PhaseDone {
			t.Fatalf("R=%d: the upgrade did not finish\nsteps: %v", r, s.steps)
		}
		extraReplicas := 0
		for _, p := range s.pods {
			if p.ordinal >= 3*(1+r) && !p.master {
				extraReplicas++
			}
		}
		if extraReplicas == 0 {
			t.Errorf("R=%d: the extra pods were released before the scale-down", r)
		}
		s.checkFinal()
	}
}

// A shard whose replica was cut off when the step opened is missing from the record. When the pods of the
// step are lost (the primary on the destination is deleted while the old one is recycled) and Redis promotes
// that replica, the shard is served by a pod outside the step and one of the destination pods replicates it.
func TestPlanAdoptsTheOwnerOfTheShardWhenItIsOutsideTheStep(t *testing.T) {
	s := newSim(t, 3, 1, true, [][]int{{4, 1}, {0, 5}, {7, 6}})
	for _, o := range []int{2, 3, 5} { // recycled, or a destination pod already attached to the shard
		s.pods[o].current = true
	}
	s.rec = &Record{Version: RecordVersion, Config: simConfig, ConfigUID: simUID, Phase: PhaseRecycle, Step: 1,
		Source: []int{3}, Destination: []int{2, 5}}

	d := Plan(Input{Snapshot: s.snapshot(), Record: s.rec, Config: simConfig, ConfigUID: simUID})
	if d.Record == nil || !slices.Equal(d.Record.Source, []int{0, 3}) || d.Wait != "" || d.Blocked != "" {
		t.Fatalf("the owner outside the step must be added to the sources, got %+v", d)
	}

	s.run(nil)
}

func TestPlanStillWaitsWhenNoPodOfTheStepFollowsAnOwner(t *testing.T) {
	s := newSim(t, 3, 1, true, [][]int{{4, 1}, {0, 5}, {7, 6}})
	s.pods[5].master, s.pods[5].masterID, s.pods[5].data = true, "", -1
	s.rec = &Record{Version: RecordVersion, Config: simConfig, ConfigUID: simUID, Phase: PhaseRecycle, Step: 1,
		Source: []int{3}, Destination: []int{2, 5}}
	d := Plan(Input{Snapshot: s.snapshot(), Record: s.rec, Config: simConfig, ConfigUID: simUID})
	if d.Record != nil || d.Blocked == "" {
		t.Fatalf("with nothing linking the step to a shard the planner must stop, got %+v", d)
	}
}

// Without replicas nothing can take over a shard that is lost: when the pod that took it over from the
// source (the extra pod) is lost while the source is recycled, both pods of the step are empty and the
// slots of the shard are covered again on another pod. The step has no shard any more, and waiting for
// one blocks the upgrade for ever: it starts over from the live topology.
func TestPlanStartsOverWhenTheShardOfTheStepIsLostWithoutReplicas(t *testing.T) {
	for _, phase := range []Phase{PhaseTransfer, PhaseRecycle} {
		t.Run(string(phase), func(t *testing.T) {
			s := newSim(t, 3, 0, true, canonical(3, 0))
			for _, o := range []int{2, 3} { // the source was recycled, the destination is the extra pod: both empty
				s.pods[o].current, s.pods[o].shard, s.pods[o].data = true, -1, -1
			}
			s.rec = &Record{Version: RecordVersion, Config: simConfig, ConfigUID: simUID, Phase: phase, Step: 2,
				Source: []int{2}, Destination: []int{3}}

			d := Plan(Input{Snapshot: s.snapshot(), Record: s.rec, Config: simConfig, ConfigUID: simUID})
			if d.Blocked != "" || d.Record == nil || d.Record.Phase != PhaseTransfer || d.Record.Final {
				t.Fatalf("the upgrade must start over with a new step, got %s", describe(d))
			}
			if slices.Contains(d.Record.Source, 2) || slices.Contains(d.Record.Source, 3) {
				t.Fatalf("the new step must not move the lost shard, got %+v", d.Record)
			}
		})
	}
}

// With replicas a replica may still be promoted, so an empty step is waited for as before.
func TestPlanDoesNotStartOverWhenTheShardOfTheStepIsLostWithReplicas(t *testing.T) {
	s := newSim(t, 3, 1, true, [][]int{{0, 4}, {1, 5}, {7, 6}})
	s.pods[2].current, s.pods[3].current = true, true
	s.rec = &Record{Version: RecordVersion, Config: simConfig, ConfigUID: simUID, Phase: PhaseRecycle, Step: 2,
		Source: []int{2}, Destination: []int{3}}
	d := Plan(Input{Snapshot: s.snapshot(), Record: s.rec, Config: simConfig, ConfigUID: simUID})
	if d.Record != nil || d.Blocked == "" {
		t.Fatalf("with replicas the planner must stop, got %s", describe(d))
	}
}

// Without replicas every owner is a shard on its own. When the slots of a lost primary are covered again on the
// extra pod while the source of the step still owns its own, the two pods of the step own slots and nothing will
// make one of them give them up: the step is dropped and a new one starts with a free pod as the destination.
func TestPlanStartsOverWhenTwoPodsOfTheStepOwnSlotsWithoutReplicas(t *testing.T) {
	s := newSim(t, 4, 0, true, canonical(4, 0))
	s.pods[2].current, s.pods[2].shard, s.pods[2].data = true, -1, -1 // the lost primary, back empty
	s.pods[4].shard, s.pods[4].data = 2, 2                            // its slots were covered on the extra pod
	s.rec = &Record{Version: RecordVersion, Config: simConfig, ConfigUID: simUID, Phase: PhaseTransfer, Step: 3,
		Source: []int{3}, Destination: []int{4}}

	d := Plan(Input{Snapshot: s.snapshot(), Record: s.rec, Config: simConfig, ConfigUID: simUID})
	if d.Blocked != "" || d.Record == nil || !slices.Equal(d.Record.Destination, []int{2}) {
		t.Fatalf("the upgrade must start over with the free pod as the destination, got %s", describe(d))
	}
}

// Without replicas a replica is never expected. Healing points the temporary replica of a lost shard at a live
// primary to be able to forget the lost one, so the destination of the step follows another shard: it is
// released and the step goes on.
func TestPlanReleasesADestinationThatFollowsAnotherShardWithoutReplicas(t *testing.T) {
	s := newSim(t, 3, 0, true, canonical(3, 0))
	s.pods[3].master, s.pods[3].masterID, s.pods[3].data = false, s.pods[0].id, 0
	s.rec = &Record{Version: RecordVersion, Config: simConfig, ConfigUID: simUID, Phase: PhaseTransfer, Step: 2,
		Source: []int{2}, Destination: []int{3}}

	d := Plan(Input{Snapshot: s.snapshot(), Record: s.rec, Config: simConfig, ConfigUID: simUID})
	want := []Action{{Kind: ActionReset, Pod: 3, Owner: 0}}
	if d.Blocked != "" || !reflect.DeepEqual(d.Actions, want) {
		t.Fatalf("the destination that follows pod 0 must be reset, got %s", describe(d))
	}
}

// A primary that was cut off when the step opened is left out of the record. When it comes back it replicates the
// pod that received its slots, so that shard has one replica more than replicasPerPrimary. That pod is not free and
// is not a source: the next step needs two free pods and finds one.
func TestPlanReleasesASurplusReplicaThatRunsTheNewTemplate(t *testing.T) {
	s := newSim(t, 3, 1, true, [][]int{{2, 5, 0}, {1, 4}, {6, 7}})
	for _, o := range []int{0, 2, 3, 5} { // recycled, or a destination pod; pod 3 is the only free pod
		s.pods[o].current = true
	}
	s.rec = &Record{Version: RecordVersion, Config: simConfig, ConfigUID: simUID, Phase: PhaseRecycle, Step: 1,
		Source: []int{3}, Destination: []int{2, 5}}

	d := Plan(Input{Snapshot: s.snapshot(), Record: s.rec, Config: simConfig, ConfigUID: simUID})
	want := []Action{{Kind: ActionReset, Pod: 0, Owner: 2, Protectors: []int{5}}}
	if !reflect.DeepEqual(d.Actions, want) || d.Wait != "" || d.Blocked != "" {
		t.Fatalf("the surplus replica must be reset with the shard protected, got %s", describe(d))
	}

	s.run(nil)
}

func TestPlanRecyclesASurplusReplicaThatRunsThePreviousTemplate(t *testing.T) {
	s := newSim(t, 3, 1, true, [][]int{{0, 3}, {2, 5, 1}, {6, 7}})
	for _, o := range []int{2, 4, 5} { // pod 4 is the only free pod
		s.pods[o].current = true
	}
	s.rec = &Record{Version: RecordVersion, Config: simConfig, ConfigUID: simUID, Phase: PhaseRecycle, Step: 1,
		Source: []int{4}, Destination: []int{2, 5}}

	d := Plan(Input{Snapshot: s.snapshot(), Record: s.rec, Config: simConfig, ConfigUID: simUID})
	want := []Action{{Kind: ActionRecycle, Pod: 1, Owner: 2, Protectors: []int{5}}}
	if !reflect.DeepEqual(d.Actions, want) || d.Wait != "" || d.Blocked != "" {
		t.Fatalf("the surplus replica must be recycled with the shard protected, got %s", describe(d))
	}

	s.run(nil)
}

func TestPlanKeepsASurplusReplicaWhileTheOthersAreSyncing(t *testing.T) {
	s := newSim(t, 3, 1, true, [][]int{{2, 5, 0}, {1, 4}, {6, 7}})
	for _, o := range []int{0, 2, 3, 5} {
		s.pods[o].current = true
	}
	s.pods[5].syncing, s.pods[5].syncLeft = true, 2
	s.rec = &Record{Version: RecordVersion, Config: simConfig, ConfigUID: simUID, Phase: PhaseRecycle, Step: 1,
		Source: []int{3}, Destination: []int{2, 5}}

	d := Plan(Input{Snapshot: s.snapshot(), Record: s.rec, Config: simConfig, ConfigUID: simUID})
	if len(d.Actions) > 0 || d.Wait == "" {
		t.Fatalf("nothing may be released while the replica that stays is syncing, got %s", describe(d))
	}
}

// A fault can land right after the step attached its destination pods. A replica cannot forget a master that is gone,
// so healing points the destination at the live primary with the fewest replicas, which is not the shard that the step
// moves (redkey-robin#222). That shard has one replica more: the step did not stop, it blocked for ever, because the
// release of the surplus took the other replica and a destination is not a candidate. The step takes another free
// pod as its destination, and goes on once the surplus is released.
func TestPlanReplacesADestinationThatFollowsAnotherShard(t *testing.T) {
	s := newSim(t, 3, 1, true, [][]int{{0, 2}, {3, 5, 4}, {7, 6}})
	for _, o := range []int{1, 2, 3, 4, 5} { // pod 1 was recreated by the fault; pod 0 still runs the previous template
		s.pods[o].current = true
	}
	s.rec = &Record{Version: RecordVersion, Config: simConfig, ConfigUID: simUID, Phase: PhaseTransfer, Step: 0,
		Source: []int{0, 1}, Destination: []int{2, 4}}

	d := s.step()
	want := []Action{{Kind: ActionReset, Pod: 5, Owner: 3, Protectors: []int{4}}}
	if !reflect.DeepEqual(d.Actions, want) || d.Blocked != "" {
		t.Fatalf("the surplus replica of the other shard must be released first, got %s", describe(d))
	}
	d = s.step()
	if d.Blocked != "" || d.Record == nil || d.Record.Phase != PhaseTransfer || !slices.Equal(d.Record.Destination, []int{2, 5}) ||
		!slices.Equal(d.Record.Source, []int{0, 1}) {
		t.Fatalf("the released pod must replace the destination that follows the other shard, got %s", describe(d))
	}

	s.run(nil)
}

// The shard that took the destination can need it: with no surplus the pod stays there and a free pod takes its place at once.
func TestPlanReplacesADestinationThatTheOtherShardNeeds(t *testing.T) {
	s := newSim(t, 3, 1, true, [][]int{{0, 2}, {3, 4}, {7, 6}})
	for _, o := range []int{1, 2, 3, 4, 5} {
		s.pods[o].current = true
	}
	s.rec = &Record{Version: RecordVersion, Config: simConfig, ConfigUID: simUID, Phase: PhaseTransfer, Step: 0,
		Source: []int{0, 1}, Destination: []int{2, 4}}

	d := Plan(Input{Snapshot: s.snapshot(), Record: s.rec, Config: simConfig, ConfigUID: simUID})
	if d.Blocked != "" || len(d.Actions) > 0 || d.Record == nil || !slices.Equal(d.Record.Destination, []int{2, 5}) {
		t.Fatalf("pod 5 must replace the destination pod 4, got %s", describe(d))
	}

	s.rec = d.Record
	s.run(nil)
}

func TestPlanWaitsForAFreePodToReplaceADestinationThatFollowsAnotherShard(t *testing.T) {
	s := newSim(t, 3, 1, true, [][]int{{0, 2}, {3, 4}, {7, 6}})
	for _, o := range []int{1, 2, 3, 4} { // pod 5 still runs the previous template: it cannot be a destination
		s.pods[o].current = true
	}
	s.rec = &Record{Version: RecordVersion, Config: simConfig, ConfigUID: simUID, Phase: PhaseTransfer, Step: 0,
		Source: []int{0, 1}, Destination: []int{2, 4}}

	d := Plan(Input{Snapshot: s.snapshot(), Record: s.rec, Config: simConfig, ConfigUID: simUID})
	if d.Blocked != "" || d.Wait == "" || d.Record != nil || len(d.Actions) > 0 {
		t.Fatalf("the step must wait for a free pod, got %s", describe(d))
	}
}

func TestPlanReplacesADestinationThatFollowsAnotherShardAfterTheFailover(t *testing.T) {
	s := newSim(t, 3, 1, true, [][]int{{2, 0}, {3, 4}, {7, 6}})
	for _, o := range []int{2, 3, 4, 5} {
		s.pods[o].current = true
	}
	s.rec = &Record{Version: RecordVersion, Config: simConfig, ConfigUID: simUID, Phase: PhaseRecycle, Step: 0,
		Source: []int{0, 1}, Destination: []int{2, 4}}

	d := Plan(Input{Snapshot: s.snapshot(), Record: s.rec, Config: simConfig, ConfigUID: simUID})
	if d.Blocked != "" || len(d.Actions) > 0 || d.Record == nil || d.Record.Phase != PhaseRecycle ||
		!slices.Equal(d.Record.Destination, []int{2, 5}) {
		t.Fatalf("pod 5 must replace the destination pod 4 in the Recycle phase, got %s", describe(d))
	}
}

func TestPlanWaitsForANotReadyPodAfterAnOOMKill(t *testing.T) {
	s := newSim(t, 3, 1, true, canonical(3, 1))
	s.step() // record the first step
	snap := s.snapshot()
	snap.Pods[6].OOMKilled = true
	snap.Pods[6].Ready = false
	d := Plan(Input{Snapshot: snap, Record: s.rec, Config: simConfig, ConfigUID: simUID})
	if !strings.Contains(d.Wait, "OOM kill") || !strings.Contains(d.Wait, "raise the memory limit") || len(d.Actions) > 0 {
		t.Fatalf("expected a wait that names the OOM kill and what to do, got %+v", d)
	}
}

// The kubelet keeps the last termination state of a container for as long as the pod lives, so a pod
// that was OOM-killed once and has recovered still reports it: it must take part in the upgrade.
func TestPlanUsesPodsThatWereOOMKilledAndRecovered(t *testing.T) {
	s := newSim(t, 3, 1, true, canonical(3, 1))
	s.pods[6].oom = true
	s.pods[7].oom = true
	for range 500 {
		if s.step().Done {
			return
		}
	}
	t.Fatal("the upgrade did not finish with reserve pods that had been OOM-killed once")
}

func TestPlanMirrorsSubstatus(t *testing.T) {
	s := newSim(t, 3, 1, true, canonical(3, 1))
	seen := map[string]bool{}
	var partitions []int
	for range 500 {
		d := s.step()
		if d.Substatus != "" {
			seen[d.Substatus] = true
			if len(partitions) == 0 || partitions[len(partitions)-1] != d.Partition {
				partitions = append(partitions, d.Partition)
			}
		}
		if d.Done {
			break
		}
	}
	for _, sub := range []string{SubstatusSyncingReplicas, SubstatusFailingOver, SubstatusRollingUpdate,
		SubstatusReleasingExtraNodes, SubstatusRemovingExtraNode} {
		if !seen[sub] {
			t.Errorf("substatus %s never mirrored", sub)
		}
	}
	if !slices.Equal(partitions, []int{2, 1, 0}) {
		t.Errorf("partitions = %v, want [2 1 0]", partitions)
	}
}

func TestRecordRoundTrip(t *testing.T) {
	rec := &Record{Version: RecordVersion, Config: "c", ConfigUID: "u", Phase: PhaseTransfer, Final: true,
		Step: 2, Source: []int{2, 5}, Destination: []int{6, 7}}
	enc, err := rec.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeRecord(enc)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%+v", *got) != fmt.Sprintf("%+v", *rec) || !got.Matches("c", "u") || got.Matches("c", "other") {
		t.Fatalf("round trip mismatch: %+v", got)
	}
}

// redkey-robin#150: the actions of a step run on the snapshot that was taken before it, which still shows as reachable
// a pod that an earlier action of the step deleted, and a CLUSTER FORGET to it waits for the dial timeouts.
func TestForgetTargetsLeaveOutTheNodePodAndThePodsDeletedByTheStep(t *testing.T) {
	snap := Snapshot{Pods: []Pod{
		{Ordinal: 0, Reachable: true},
		{Ordinal: 1, Reachable: true},
		{Ordinal: 2, Reachable: false},
		{Ordinal: 3, Reachable: true},
		{Ordinal: 4, Reachable: true},
	}}

	var got []int
	for _, p := range forgetTargets(snap, 1, map[int]bool{3: true}) {
		got = append(got, p.Ordinal)
	}
	if want := []int{0, 4}; !reflect.DeepEqual(got, want) {
		t.Errorf("forget targets = %v, want %v: not the pod of the node (1), a pod that does not answer (2) nor a pod "+
			"that the step deleted (3)", got, want)
	}
	if got := forgetTargets(snap, 1, nil); len(got) != 3 {
		t.Errorf("without deleted pods the targets are the 3 other reachable ones, got %d", len(got))
	}
}
