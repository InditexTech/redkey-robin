// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	goredis "github.com/redis/go-redis/v9"

	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
	"github.com/inditextech/redkey-robin/internal/upgrade"
)

// The shard-by-shard Rolling N+1 engine runs here against real redis-server processes. upgradeSim
// plays the StatefulSet: every ordinal is a redis-server; deleting a pod shuts it down (gracefully,
// like SIGTERM) and starts it again "with the new template", keeping its data directory when the
// cluster is persistent and wiping it when it is ephemeral. A new engine is built for every step,
// as a restarted Robin would, so every scenario also proves the upgrade resumes from the record.

const upgradeKeys = 300

type upgradePod struct {
	server  *redisServer
	current bool
	down    bool
	// hung reports that the process is stopped (SIGSTOP): the kernel still accepts connections, and nothing answers,
	// like a Redis whose event loop is blocked.
	hung bool
	// notReady makes the pod report not Ready, as a pod that is starting or whose Redis is gone.
	notReady bool
}

type upgradeSim struct {
	ctx        context.Context
	p, r       int
	ephemeral  bool
	pods       []*upgradePod
	record     string
	substatus  []string
	partitions []int
}

func startUpgradeServer(name string, ephemeral bool, extra ...string) *redisServer {
	GinkgoHelper()
	s := &redisServer{name: name, port: freeRedisPort(), dir: GinkgoT().TempDir()}
	persistence := "appendonly yes"
	if ephemeral {
		persistence = "appendonly no\nsave \"\""
	}
	conf := strings.Join([]string{
		fmt.Sprintf("port %d", s.port),
		"bind 127.0.0.1",
		"dir " + s.dir,
		"logfile " + filepath.Join(s.dir, "redis.log"),
		"cluster-enabled yes",
		"cluster-node-timeout 5000",
		"cluster-require-full-coverage no",
		"cluster-allow-reads-when-down yes",
		"cluster-allow-replica-migration no",
		"cluster-config-file " + filepath.Join(s.dir, "nodes.conf"),
		persistence,
		strings.Join(extra, "\n"),
	}, "\n") + "\n"
	Expect(os.WriteFile(filepath.Join(s.dir, "redis.conf"), []byte(conf), 0o600)).To(Succeed())
	s.start()
	DeferCleanup(func() {
		if s.cmd != nil && s.cmd.Process != nil {
			_ = s.cmd.Process.Kill()
			_ = s.cmd.Wait()
		}
	})
	return s
}

// newUpgradeSim starts P(1+R) regular pods with the canonical layout and the 1+R extra pods, met
// into the cluster as empty primaries, and writes upgradeKeys keys. extra is added to the configuration of every pod.
func newUpgradeSim(ctx context.Context, p, r int, ephemeral bool, extra ...string) *upgradeSim {
	GinkgoHelper()
	requireRedisBinaries()
	s := &upgradeSim{ctx: ctx, p: p, r: r, ephemeral: ephemeral}
	regular := p * (1 + r)
	for o := range regular + 1 + r {
		srv := startUpgradeServer(fmt.Sprintf("pod-%d", o), ephemeral, extra...)
		s.pods = append(s.pods, &upgradePod{server: srv, current: o >= regular})
	}
	primaries := make([]*redisServer, p)
	for i := range p {
		primaries[i] = s.pods[i].server
	}
	formRedisCluster(ctx, primaries...)
	for o := p; o < len(s.pods); o++ {
		meetRedis(ctx, s.pods[0].server, s.pods[o].server)
	}
	s.waitConverged()
	for i := range p {
		primaryID := s.pods[i].server.id(ctx)
		for j := range r {
			Expect(s.pods[p+i*r+j].server.client().ClusterReplicate(ctx, primaryID)).To(Succeed())
		}
	}
	s.waitLinked()
	writeRedisKeys(ctx, s.pods[0].server, upgradeKeys)
	return s
}

func (s *upgradeSim) live() []*redisServer {
	var out []*redisServer
	for _, p := range s.pods {
		if !p.down {
			out = append(out, p.server)
		}
	}
	return out
}

func (s *upgradeSim) waitConverged() {
	GinkgoHelper()
	waitRedisConverged(s.ctx, s.live()...)
}

// waitLinked waits until every replica has completed its sync.
func (s *upgradeSim) waitLinked() {
	GinkgoHelper()
	eventuallyRedis(func(g Gomega) {
		for _, srv := range s.live() {
			st, err := srv.client().GetSelfState(s.ctx)
			g.Expect(err).NotTo(HaveOccurred())
			if !st.Master {
				g.Expect(st.LinkUp && !st.Syncing).To(BeTrue(), "%s not synced", srv.name)
			}
		}
	})
}

// deletePod models Kubernetes deleting the pod and the StatefulSet recreating it with the new
// template: the server is shut down now and started again on the next listing, on a new port (a
// recreated pod gets a new IP) and, when ephemeral, without its data or cluster identity.
func (s *upgradeSim) deletePod(ordinal int) {
	GinkgoHelper()
	p := s.pods[ordinal]
	if p.down {
		return
	}
	if p.hung {
		// The kubelet kills a container that does not stop within its grace period.
		_ = p.server.cmd.Process.Kill()
		_ = p.server.cmd.Wait()
		p.server.cmd, p.hung = nil, false
	} else {
		p.server.stop()
	}
	if s.ephemeral {
		entries, err := os.ReadDir(p.server.dir)
		Expect(err).NotTo(HaveOccurred())
		for _, e := range entries {
			if e.Name() != "redis.conf" && e.Name() != "redis.log" {
				Expect(os.RemoveAll(filepath.Join(p.server.dir, e.Name()))).To(Succeed())
			}
		}
	}
	confPath := filepath.Join(p.server.dir, "redis.conf")
	conf, err := os.ReadFile(confPath)
	Expect(err).NotTo(HaveOccurred())
	newPort := freeRedisPort()
	oldLine, newLine := fmt.Sprintf("port %d\n", p.server.port), fmt.Sprintf("port %d\n", newPort)
	conf = []byte(strings.Replace(string(conf), oldLine, newLine, 1))
	Expect(os.WriteFile(confPath, conf, 0o600)).To(Succeed())
	p.server.port = newPort
	p.current, p.down = true, true
}

// crashInPlace kills the Redis of a pod and starts it again at once on the same address and data directory, as the
// kubelet restarts a crashed container: it comes back before the cluster flags it as failed, with what its AOF holds.
func (s *upgradeSim) crashInPlace(ordinal int) {
	GinkgoHelper()
	srv := s.pods[ordinal].server
	_ = srv.cmd.Process.Kill()
	_ = srv.cmd.Wait()
	srv.cmd = nil
	srv.start()
}

func (s *upgradeSim) Pods(context.Context) ([]upgrade.PodInput, error) {
	out := make([]upgrade.PodInput, 0, len(s.pods))
	for o, p := range s.pods {
		if p.down {
			p.server.start()
			p.down = false
			out = append(out, upgrade.PodInput{Ordinal: o, Exists: false})
			continue
		}
		out = append(out, upgrade.PodInput{
			Ordinal: o, Exists: true, Ready: !p.notReady, Current: p.current, Addr: p.server.addr(),
		})
	}
	return out, nil
}

func (s *upgradeSim) DeletePod(_ context.Context, ordinal int) error {
	s.deletePod(ordinal)
	return nil
}

// HealMembership mirrors Robin's membership healing: it forgets slotless entries whose address is
// no longer a live pod (the previous identity of a recreated pod) and meets live pods the cluster
// does not know. A slot-owning entry is left to Redis' own failover.
func (s *upgradeSim) HealMembership(ctx context.Context) (bool, error) {
	// A hung pod is a live pod: its entry is not forgotten (Robin only forgets it once the cluster flags it as
	// failing). No command is sent to it, which would only wait for its timeouts.
	var live []*redisServer
	liveAddrs := map[string]bool{}
	for _, p := range s.pods {
		if p.down {
			continue
		}
		liveAddrs[p.server.addr()] = true
		if !p.hung {
			live = append(live, p.server)
		}
	}
	changed := false
	ref := live[0].client()
	nodes, err := ref.GetClusterNodes(ctx)
	if err != nil {
		return false, err
	}
	known := map[string]bool{}
	for _, n := range nodes {
		known[n.ID] = true
		addr, _, _ := strings.Cut(n.Addr, "@")
		if strings.Contains(n.Flags, "myself") || liveAddrs[addr] || redis.OwnsSlots(n.Slots) {
			continue
		}
		for _, srv := range live {
			_ = srv.client().ClusterForget(ctx, n.ID)
		}
		changed = true
	}
	for _, srv := range live {
		id, _ := srv.client().ClusterMyID(ctx)
		if !known[id] {
			_ = ref.ClusterMeet(ctx, "127.0.0.1", srv.port)
			changed = true
		}
	}
	if changed {
		time.Sleep(time.Second)
	}
	return changed, nil
}

// PromoteReplicasOfDeadPrimaries runs Robin's promotion on every pod that is not down.
func (s *upgradeSim) PromoteReplicasOfDeadPrimaries(ctx context.Context) (bool, error) {
	nodes := make([]health.Node, 0, len(s.pods))
	for o, p := range s.pods {
		if !p.down && !p.hung {
			nodes = append(nodes, health.Node{Name: fmt.Sprintf("pod-%d", o), Addr: p.server.addr()})
		}
	}
	hr := reconciler.NewHealthReconciler(nil, func(addr, password string) *redis.Client {
		return redis.NewClient(addr, password)
	}, config.NewRuntimeConfig(), slog.New(slog.NewTextHandler(GinkgoWriter, nil)))
	return hr.PromoteReplicasOfDeadPrimaries(ctx, nodes, "")
}

func (s *upgradeSim) LoadRecord(context.Context) (*upgrade.Record, error) {
	if s.record == "" {
		return nil, nil
	}
	return upgrade.DecodeRecord(s.record)
}

func (s *upgradeSim) SaveRecord(_ context.Context, rec *upgrade.Record) error {
	enc, err := rec.Encode()
	s.record = enc
	return err
}

func (s *upgradeSim) DeleteRecord(context.Context) error {
	s.record = ""
	return nil
}

func (s *upgradeSim) SetStatus(_ context.Context, substatus string, partition int) {
	if len(s.substatus) == 0 || s.substatus[len(s.substatus)-1] != substatus {
		s.substatus = append(s.substatus, substatus)
	}
	if len(s.partitions) == 0 || s.partitions[len(s.partitions)-1] != partition {
		s.partitions = append(s.partitions, partition)
	}
}

func (s *upgradeSim) engine() *upgrade.Engine {
	return upgrade.NewEngine(upgrade.Config{
		Primaries: s.p, ReplicasPerPrimary: s.r, Ephemeral: s.ephemeral,
		ConfigName: "cfg", ConfigUID: "uid", FailoverTimeout: 10 * time.Second,
	}, s)
}

func (s *upgradeSim) currentRecord() *upgrade.Record {
	rec, _ := s.LoadRecord(s.ctx)
	return rec
}

// run steps a new engine each time until the upgrade is done, calling hook before every step.
func (s *upgradeSim) run(hook func(rec *upgrade.Record)) {
	GinkgoHelper()
	deadline := time.Now().Add(4 * time.Minute)
	for time.Now().Before(deadline) {
		if hook != nil {
			hook(s.currentRecord())
		}
		res, err := s.engine().Step(s.ctx)
		if err != nil {
			GinkgoWriter.Printf("step error (retried): %v\n", err)
		}
		if res.Wait != "" {
			GinkgoWriter.Printf("waiting: %s\n", res.Wait)
		}
		Expect(res.Blocked).To(BeEmpty())
		if res.Done {
			return
		}
		if !res.Progress {
			time.Sleep(300 * time.Millisecond)
		}
	}
	Fail(fmt.Sprintf("upgrade did not finish; record %s", s.record))
}

// shardRanges returns the slot ranges of every slot owner, keyed by its ordinal.
func (s *upgradeSim) shardRanges() map[int]string {
	GinkgoHelper()
	out := map[int]string{}
	for o, p := range s.pods {
		nodes, err := p.server.client().GetClusterNodes(s.ctx)
		Expect(err).NotTo(HaveOccurred())
		for _, n := range nodes {
			if strings.Contains(n.Flags, "myself") && strings.Contains(n.Flags, "master") && redis.OwnsSlots(n.Slots) {
				out[o] = n.Slots
			}
		}
	}
	return out
}

func sortedValues(m map[int]string) []string {
	return slices.Sorted(func(yield func(string) bool) {
		for _, v := range m {
			if !yield(v) {
				return
			}
		}
	})
}

// expectUpgraded checks the end state: same slot ranges as before, P shards on regular pods with R
// synced replicas each, every pod on the new template, no extra pod owning slots, and every key readable. The
// extra pods are not reset: the scale-down deletes them as they are (redkey-robin#154).
func (s *upgradeSim) expectUpgraded(rangesBefore map[int]string) {
	GinkgoHelper()
	regular := s.p * (1 + s.r)
	var ranges map[int]string
	eventuallyRedis(func(g Gomega) {
		ranges = s.shardRanges()
		g.Expect(sortedValues(ranges)).To(Equal(sortedValues(rangesBefore)), "slot ranges changed")
	})
	for o := range ranges {
		Expect(o).To(BeNumerically("<", regular), "shard served by extra pod %d", o)
	}
	ids := map[string]int{}
	for o := range ranges {
		ids[s.pods[o].server.id(s.ctx)] = o
	}
	eventuallyRedis(func(g Gomega) {
		replicas := map[int]int{}
		for o := range regular {
			st, err := s.pods[o].server.client().GetSelfState(s.ctx)
			g.Expect(err).NotTo(HaveOccurred())
			if !st.Master {
				owner, ok := ids[st.MasterID]
				g.Expect(ok).To(BeTrue(), "pod %d replicates a non-owner", o)
				g.Expect(st.LinkUp && !st.Syncing).To(BeTrue(), "pod %d not synced", o)
				replicas[owner]++
			}
		}
		for o := range ranges {
			g.Expect(replicas[o]).To(Equal(s.r), "replicas of shard on pod %d", o)
		}
	})
	for o, p := range s.pods {
		Expect(p.current).To(BeTrue(), "pod %d still runs the previous template", o)
		if o >= regular {
			st, err := p.server.client().GetSelfState(s.ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(st.Slots).To(BeZero(), "extra pod %d still owns slots", o)
		}
	}
	expectRedisKeysReadable(s.ctx, s.pods[0].server, upgradeKeys)
}

// failoverTo promotes a synced replica with a coordinated failover, as a planned failover would.
func (s *upgradeSim) failoverTo(ordinal int) {
	GinkgoHelper()
	c := s.pods[ordinal].server.client()
	Expect(c.ClusterFailover(s.ctx)).To(Succeed())
	eventuallyRedis(func(g Gomega) {
		st, err := c.GetSelfState(s.ctx)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(st.Master && st.Slots > 0).To(BeTrue())
	})
	s.waitLinked()
}

// noFailoverSetting returns the value of cluster-replica-no-failover of the server.
func noFailoverSetting(ctx context.Context, srv *redisServer) string {
	GinkgoHelper()
	c := goredis.NewClient(&goredis.Options{Addr: srv.addr()})
	defer func() { _ = c.Close() }()
	values, err := c.ConfigGet(ctx, "cluster-replica-no-failover").Result()
	Expect(err).NotTo(HaveOccurred())
	return values["cluster-replica-no-failover"]
}

// ordinalOfNode returns the ordinal of the pod whose Redis node has the given ID.
func (s *upgradeSim) ordinalOfNode(id string) int {
	GinkgoHelper()
	for o, p := range s.pods {
		if !p.down && p.server.id(s.ctx) == id {
			return o
		}
	}
	Fail("no pod has the node " + id)
	return -1
}

// dumpPods prints the state of every pod, for a scenario that failed.
func (s *upgradeSim) dumpPods() {
	for o, p := range s.pods {
		if p.hung || p.down {
			GinkgoWriter.Printf("pod %d: hung=%v down=%v\n", o, p.hung, p.down)
			continue
		}
		st, err := p.server.client().GetSelfState(s.ctx)
		GinkgoWriter.Printf("pod %d: id=%s master=%v masterID=%s slots=%d linkUp=%v syncing=%v err=%v\n",
			o, st.ID, st.Master, st.MasterID, st.Slots, st.LinkUp, st.Syncing, err)
		if nodes, err := p.server.client().GetClusterNodes(s.ctx); err == nil {
			for _, n := range nodes {
				GinkgoWriter.Printf("    %s %s %s %s %s\n", n.ID, n.Addr, n.Flags, n.Primary, n.Slots)
			}
		}
	}
}

// hang stops the process of the pod without stopping the pod (see upgradePod.hung).
func (s *upgradeSim) hang(ordinal int) {
	GinkgoHelper()
	p := s.pods[ordinal]
	Expect(p.server.cmd.Process.Signal(syscall.SIGSTOP)).To(Succeed())
	p.hung = true
	DeferCleanup(func() {
		if p.hung && p.server.cmd != nil {
			_ = p.server.cmd.Process.Signal(syscall.SIGCONT)
		}
	})
}

// ownerIn returns the ordinal among pods that owns slots, or -1.
func (s *upgradeSim) ownerIn(pods []int) int {
	for _, o := range pods {
		if s.pods[o].down {
			continue
		}
		st, err := s.pods[o].server.client().GetSelfState(s.ctx)
		if err == nil && st.Master && st.Slots > 0 {
			return o
		}
	}
	return -1
}

var _ = Describe("Shard-by-shard Rolling N+1 upgrade engine (real Redis)", Label("redis", "upgrade"), func() {
	ctx := context.Background()

	It("upgrades a canonical ephemeral cluster with replicas", func() {
		s := newUpgradeSim(ctx, 3, 1, true)
		before := s.shardRanges()
		s.run(nil)
		s.expectUpgraded(before)
		Expect(s.substatus).To(ContainElements(upgrade.SubstatusSyncingReplicas, upgrade.SubstatusFailingOver,
			upgrade.SubstatusRollingUpdate, upgrade.SubstatusReleasingExtraNodes, upgrade.SubstatusRemovingExtraNode))
		Expect(s.partitions).To(HaveExactElements(2, 1, 0))
	})

	It("upgrades a persistent cluster whose roles were swapped by a failover", func() {
		s := newUpgradeSim(ctx, 3, 1, false)
		s.failoverTo(3) // pod 3 now serves the shard of pod 0
		before := s.shardRanges()
		s.run(nil)
		s.expectUpgraded(before)
	})

	It("upgrades an ephemeral cluster with a single primary", func() {
		s := newUpgradeSim(ctx, 1, 1, true)
		before := s.shardRanges()
		s.run(nil)
		s.expectUpgraded(before)
	})

	It("upgrades a persistent cluster without replicas", func() {
		s := newUpgradeSim(ctx, 3, 0, false)
		before := s.shardRanges()
		s.run(nil)
		s.expectUpgraded(before)
	})

	// redkey-robin#130: the reserve is a replica of the shard it receives, and Redis would promote it by itself when the
	// primary is isolated, losing what the primary acknowledged meanwhile. A cluster without replicas has no failover.
	It("keeps the reserve of a persistent cluster without replicas from taking a shard over by itself", func() {
		s := newUpgradeSim(ctx, 3, 0, false)
		before := s.shardRanges()
		isolated := false
		sawReplica := false
		s.run(func(*upgrade.Record) {
			for o, p := range s.pods {
				if p.down {
					continue
				}
				st, err := p.server.client().GetSelfState(ctx)
				if err != nil || st.Master {
					continue
				}
				sawReplica = true
				Expect(noFailoverSetting(ctx, p.server)).To(Equal("yes"), "pod %d is a replica that can take a shard over", o)
				if isolated || !st.LinkUp || st.Syncing {
					continue
				}
				// Its primary is lost for longer than the node timeout, as in a partition or a kill.
				owner := s.ordinalOfNode(st.MasterID)
				s.pods[owner].server.stop()
				time.Sleep(12 * time.Second)
				after, err := p.server.client().GetSelfState(ctx)
				Expect(err).NotTo(HaveOccurred())
				Expect(after.Master).To(BeFalse(), "pod %d took the shard of pod %d over by itself", o, owner)
				s.pods[owner].server.start()
				s.waitConverged()
				isolated = true
			}
		})
		Expect(sawReplica && isolated).To(BeTrue(), "the upgrade never had a synced replica to isolate its primary from")
		s.expectUpgraded(before)
		// The extra pods are left as they are for the scale-down to delete them (redkey-robin#154): one that is a
		// replica keeps the setting, which still keeps it from taking the shard over until it is gone.
		for o, p := range s.pods[:s.p*(1+s.r)] {
			Expect(noFailoverSetting(ctx, p.server)).To(Equal("no"), "pod %d keeps the setting of a replica", o)
		}
	})

	It("leaves the setting of the replicas alone when the cluster has replicas or is ephemeral", func() {
		for _, ephemeral := range []bool{true, false} {
			replicas := 1
			if ephemeral {
				replicas = 0
			}
			s := newUpgradeSim(ctx, 3, replicas, ephemeral)
			before := s.shardRanges()
			s.run(func(*upgrade.Record) {
				for o, p := range s.pods {
					if !p.down {
						Expect(noFailoverSetting(ctx, p.server)).To(Equal("no"), "pod %d (ephemeral=%v)", o, ephemeral)
					}
				}
			})
			s.expectUpgraded(before)
		}
	})

	It("keeps every key when the source primary is deleted during a transfer (ephemeral)", func() {
		s := newUpgradeSim(ctx, 3, 1, true)
		before := s.shardRanges()
		deleted := false
		s.run(func(rec *upgrade.Record) {
			if deleted || rec == nil || rec.Phase != upgrade.PhaseTransfer || rec.Final || rec.Step != 1 {
				return
			}
			if owner := s.ownerIn(rec.Source); owner >= 0 {
				deleted = true
				s.deletePod(owner)
			}
		})
		Expect(deleted).To(BeTrue())
		s.expectUpgraded(before)
	})

	It("keeps every key when the promoted primary is deleted right after the failover (persistent)", func() {
		s := newUpgradeSim(ctx, 3, 1, false)
		before := s.shardRanges()
		deleted := false
		s.run(func(rec *upgrade.Record) {
			if deleted || rec == nil || rec.Phase != upgrade.PhaseRecycle || rec.Final || rec.Step != 1 {
				return
			}
			if owner := s.ownerIn(rec.Destination); owner >= 0 {
				deleted = true
				s.deletePod(owner)
			}
		})
		Expect(deleted).To(BeTrue())
		s.expectUpgraded(before)
	})

	// redkey-robin#187 (chaos run 50564347445): the Redis of the pod that has just taken a shard over crashes and
	// comes back in place before the cluster flags it as failed, with its slots and what its AOF holds. After a full
	// sync, the AOF only holds the shard once the rewrite that follows the sync finishes, which the key save delay
	// slows down: a failover before it ends would bring the pod back with the data from before the sync, and the
	// previous primary, now its replica, would resynchronize from it.
	It("keeps every key when each promoted primary crashes in place right after its failover (persistent)", func() {
		s := newUpgradeSim(ctx, 3, 0, false, "rdb-key-save-delay 10000")
		before := s.shardRanges()
		sawPersisting := false
		crashed := map[string]bool{}
		s.run(func(rec *upgrade.Record) {
			if rec == nil || rec.Phase == upgrade.PhaseDone {
				return
			}
			for _, o := range rec.Destination {
				st, err := s.pods[o].server.client().GetSelfState(ctx)
				if err == nil && !st.Master && st.LinkUp && !st.Syncing && st.Persisting {
					sawPersisting = true
				}
			}
			step := fmt.Sprintf("final=%v step=%d", rec.Final, rec.Step)
			if owner := s.ownerIn(rec.Destination); owner >= 0 && !crashed[step] {
				crashed[step] = true
				s.crashInPlace(owner)
			}
		})
		Expect(sawPersisting).To(BeTrue(), "no destination pod was seen writing its AOF after its sync")
		Expect(crashed).To(HaveLen(4), "one crash after each failover, the final one included")
		s.expectUpgraded(before)
	})

	// redkey-robin#146: the old primary of a shard hangs right after the coordinated failover. Deleting it is what the
	// step does next, so an ephemeral cluster recycles it without waiting for it to answer.
	It("recycles the sources of a step that hang after the failover (ephemeral)", func() {
		s := newUpgradeSim(ctx, 3, 1, true)
		before := s.shardRanges()
		var hung []int
		waits := 0
		deadline := time.Now().Add(8 * time.Minute)
		for {
			if !time.Now().Before(deadline) {
				s.dumpPods()
				Fail(fmt.Sprintf("upgrade did not finish; record %s", s.record))
			}
			rec := s.currentRecord()
			if len(hung) == 0 && rec != nil && rec.Phase == upgrade.PhaseTransfer && !rec.Final && rec.Step == 1 &&
				s.ownerIn(rec.Destination) >= 0 {
				for _, x := range rec.Source {
					if !slices.Contains(rec.Destination, x) {
						s.hang(x)
						hung = append(hung, x)
					}
				}
			}
			res, err := s.engine().Step(ctx)
			if err != nil {
				GinkgoWriter.Printf("step error (retried): %v\n", err)
			}
			if strings.Contains(res.Wait, "is not reachable") {
				waits++
				GinkgoWriter.Printf("waiting: %s\n", res.Wait)
			}
			Expect(res.Blocked).To(BeEmpty())
			if res.Done {
				break
			}
			if !res.Progress {
				time.Sleep(300 * time.Millisecond)
			}
		}
		Expect(hung).NotTo(BeEmpty(), "the failover of the first step was never seen")
		Expect(waits).To(BeZero(), "the engine waited for a hung source")
		for _, x := range hung {
			Expect(s.pods[x].hung).To(BeFalse(), "pod %d was not recycled", x)
		}
		s.expectUpgraded(before)
	})

	It("refuses to recycle a pod that does not answer unless the owner shows it holds no slots (ephemeral)", func() {
		s := newUpgradeSim(ctx, 3, 1, true)
		pods, err := s.Pods(ctx)
		Expect(err).NotTo(HaveOccurred())
		snap := upgrade.Inspect(ctx, 3, 1, pods, "")
		s.hang(0)
		snap.Pods[0].Reachable = false
		// Pod 1 serves another shard with pod 4 as its replica, so the shard guard passes, and it sees pod 0 as the
		// primary with slots that it is.
		recycle := upgrade.Action{Kind: upgrade.ActionRecycle, Pod: 0, Owner: 1, Protectors: []int{4}}
		Expect(s.engine().Execute(ctx, snap, recycle)).To(MatchError(ContainSubstring("sees it as a primary with slots")))
		persistent := upgrade.NewEngine(upgrade.Config{
			Primaries: 3, ReplicasPerPrimary: 1, ConfigName: "cfg", ConfigUID: "uid",
		}, s)
		Expect(persistent.Execute(ctx, snap, recycle)).To(MatchError(ContainSubstring("does not answer")))
		Expect(s.pods[0].hung).To(BeTrue(), "the pod was deleted")
	})

	// redkey-robin#164: Redis does not let a replica start another election until 2 × 2 × cluster-node-timeout after
	// its last one, so when a shard loses its primary twice in a short while its replica only takes over if Robin
	// promotes it. During an upgrade the membership healing that does it waited for every pod to be Ready, and the pod
	// it waited for was the one that replaced the lost primary.
	It("promotes the replica of a dead primary while a pod is not Ready", func() {
		s := newUpgradeSim(ctx, 3, 1, true)
		// Pod 4 replicates pod 1; it must not take the shard over by itself, as after a recent election.
		Expect(s.pods[4].server.client().ConfigSet(ctx, "cluster-replica-no-failover", "yes")).To(Succeed())
		s.pods[7].notReady = true
		By("losing the primary of pod 4 while pod 7 is not Ready")
		s.pods[1].server.stop()
		s.pods[1].notReady = true
		lostID := ""
		eventuallyRedis(func(g Gomega) {
			nodes, err := s.pods[0].server.client().GetClusterNodes(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			for _, n := range nodes {
				if redis.OwnsSlots(n.Slots) && strings.Contains(n.Flags, "fail") && !strings.Contains(n.Flags, "fail?") {
					lostID = n.ID
				}
			}
			g.Expect(lostID).NotTo(BeEmpty(), "the cluster has not flagged the lost primary yet")
		})
		st, err := s.pods[4].server.client().GetSelfState(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(st.Master).To(BeFalse(), "Redis promoted the replica by itself: the scenario needs it not to")

		res, err := s.engine().Step(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.Progress).To(BeTrue(), "the step did not report the promotion")
		eventuallyRedis(func(g Gomega) {
			st, err := s.pods[4].server.client().GetSelfState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(st.Master && st.Slots > 0).To(BeTrue(), "the replica of the dead primary was not promoted")
		})
	})

	It("reports whether a replica holds a complete copy before promoting it", func() {
		requireRedisBinaries()
		m := startUpgradeServer("primary", false)
		a := startUpgradeServer("synced-replica", false)
		b := startUpgradeServer("new-replica", false)
		formRedisCluster(ctx, m)
		meetRedis(ctx, m, a)
		meetRedis(ctx, m, b)
		waitRedisConverged(ctx, m, a, b)
		writeRedisKeys(ctx, m, 50)
		Expect(a.client().ClusterReplicate(ctx, m.id(ctx))).To(Succeed())
		eventuallyRedis(func(g Gomega) {
			_, synced, err := a.client().ReplicaSyncedOffset(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(synced).To(BeTrue())
		})
		// The primary waits repl-diskless-sync-delay (5s) before the transfer, so a replica attached
		// now has not loaded any data yet.
		Expect(b.client().ClusterReplicate(ctx, m.id(ctx))).To(Succeed())
		_, synced, err := b.client().ReplicaSyncedOffset(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(synced).To(BeFalse(), "a replica still waiting for its first full sync holds no copy")
		_, synced, err = m.client().ReplicaSyncedOffset(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(synced).To(BeFalse(), "a primary is not a replica")
	})

	It("refuses to reset, recycle or promote against the guards", func() {
		s := newUpgradeSim(ctx, 3, 1, false)
		pods, err := s.Pods(ctx)
		Expect(err).NotTo(HaveOccurred())
		snap := upgrade.Inspect(ctx, 3, 1, pods, "")
		// The planner tells two pods that claim the same shard from two shards by the slots each claims.
		ranges := map[string]bool{}
		for o := range 3 {
			Expect(snap.Pods[o].SlotRanges).NotTo(BeEmpty(), "pod %d serves a shard", o)
			ranges[snap.Pods[o].SlotRanges] = true
		}
		Expect(ranges).To(HaveLen(3), "each primary claims its own slots")
		Expect(snap.Pods[3].SlotRanges).To(BeEmpty(), "a replica claims no slots")
		e := s.engine()
		// Pod 0 serves a shard: never reset or recycled.
		Expect(e.Execute(ctx, snap, upgrade.Action{Kind: upgrade.ActionReset, Pod: 0, Owner: -1})).
			To(MatchError(ContainSubstring("owns")))
		Expect(e.Execute(ctx, snap, upgrade.Action{Kind: upgrade.ActionRecycle, Pod: 0, Owner: -1})).
			To(MatchError(ContainSubstring("owns")))
		// Pod 3 replicates pod 0; recycling it requires the protectors to replicate pod 0.
		Expect(e.Execute(ctx, snap, upgrade.Action{Kind: upgrade.ActionRecycle, Pod: 3, Owner: 0, Protectors: []int{6}})).
			To(MatchError(ContainSubstring("not a synced replica")))
		// Pod 6 is an empty primary, not a replica of pod 0: no failover.
		Expect(e.Execute(ctx, snap, upgrade.Action{Kind: upgrade.ActionFailover, Pod: 6, Target: 0})).
			To(MatchError(ContainSubstring("not a synced replica")))
		Expect(s.shardRanges()).To(HaveLen(3))
		expectRedisKeysReadable(ctx, s.pods[0].server, upgradeKeys)
	})
})
