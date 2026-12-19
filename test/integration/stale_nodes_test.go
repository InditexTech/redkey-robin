// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	goredis "github.com/redis/go-redis/v9"

	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
)

var _ = Describe("Stale node state on reused volumes (integration, real Redis)", Label("redis"), func() {
	const (
		testKeys    = 200
		specTimeout = 5 * time.Minute
		// forgetBlacklistTTL is Redis' CLUSTER FORGET blacklist (60s) plus a safety margin.
		forgetBlacklistTTL = 62 * time.Second
	)

	BeforeEach(func() {
		requireRedisBinaries()
	})

	// rollingUpgradeLeavesStaleExtra reproduces the state a Rolling N+1 upgrade leaves behind on
	// the extra node of a persistent cluster:
	//   - the extra node joins and receives every slot of node 0;
	//   - node 0 is recycled (reset to a pristine node, as flushAndPersistNode does) and met back;
	//   - the extra node's slots are moved back to the (empty) node 0, which makes Redis demote the
	//     extra to a replica of node 0 even with cluster-allow-replica-migration no;
	//   - the extra node is forgotten and stopped (StatefulSet scale-down), its data dir (the
	//     retained PVC with deletePVC=false) keeping that stale replica identity.
	//
	// It returns the three primaries and the stopped extra node.
	rollingUpgradeLeavesStaleExtra := func(ctx context.Context) ([]*redisServer, *redisServer) {
		n0, n1, n2 := startRedisServer("node-0"), startRedisServer("node-1"), startRedisServer("node-2")
		formRedisCluster(ctx, n0, n1, n2)
		writeRedisKeys(ctx, n0, testKeys)

		extra := startRedisServer("extra")
		meetRedis(ctx, n0, extra)
		waitRedisConverged(ctx, n0, n1, n2, extra)

		reshardAllRedis(ctx, n0, extra)
		oldN0 := n0.id(ctx)
		_, err := n0.client().ResetToPristine(ctx)
		Expect(err).NotTo(HaveOccurred())
		forgetRedisNode(ctx, oldN0, n1, n2, extra)
		meetRedis(ctx, n1, n0)
		waitRedisConverged(ctx, n0, n1, n2, extra)

		reshardAllRedis(ctx, extra, n0)
		eventuallyRedis(func(g Gomega) {
			g.Expect(extra.client().IsReplica(ctx)).To(BeTrue(), "extra should be demoted to a replica once drained")
		})
		expectRedisKeysReadable(ctx, n0, testKeys)

		forgetRedisNode(ctx, extra.id(ctx), n0, n1, n2)
		extra.stop()
		return []*redisServer{n0, n1, n2}, extra
	}

	// Second Rolling N+1 upgrade: the extra node remounts the retained volume, comes up as a stale
	// replica, and must be reset to a pristine empty master before being met, after which it is a
	// valid reshard destination.
	It("resets an extra node resuming a stale replica identity into a valid reshard target", func(ctx SpecContext) {
		primaries, extra := rollingUpgradeLeavesStaleExtra(ctx)
		n0, n2 := primaries[0], primaries[2]

		extra.start()
		stale := extra.state(ctx)
		Expect(stale.IsReplica).To(BeTrue(), "remounted extra should resume as a replica")
		Expect(stale.KnownNodes).To(BeNumerically(">", 1))
		Expect(stale.Pristine()).To(BeFalse())

		newID, err := extra.client().ResetToPristine(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(newID).NotTo(Equal(stale.ID), "reset should generate a new node ID")
		Expect(extra.state(ctx).Pristine()).To(BeTrue())

		extra.restart()
		st := extra.state(ctx)
		Expect(st.Pristine()).To(BeTrue(), "reset should survive a restart: %+v", st)
		Expect(st.ID).To(Equal(newID))

		meetRedis(ctx, n0, extra)
		waitRedisConverged(ctx, append(primaries, extra)...)
		reshardAllRedis(ctx, n2, extra)
		st = extra.state(ctx)
		Expect(st.IsReplica).To(BeFalse())
		Expect(st.OwnsSlots).To(BeTrue())
		expectRedisKeysReadable(ctx, n0, testKeys)
	}, NodeTimeout(specTimeout))

	// Clusters already stuck by the bug: the stale extra was met under its old identity and the
	// cluster lists it as a replica of node 0. Resetting it and forgetting its old ID cluster-wide
	// lets it rejoin as the expected empty primary.
	It("recovers a stale extra node already met as a replica", func(ctx SpecContext) {
		primaries, extra := rollingUpgradeLeavesStaleExtra(ctx)
		n0, n1, n2 := primaries[0], primaries[1], primaries[2]

		// CLUSTER FORGET blacklists the forgotten ID for 60s. In a real cluster the stale extra is
		// met again by the NEXT upgrade, long after that; wait it out so node-0 accepts it.
		time.Sleep(forgetBlacklistTTL)

		extra.start()
		oldID := extra.id(ctx)
		meetRedis(ctx, n0, extra)
		waitRedisConverged(ctx, n0, n1, n2, extra)
		eventuallyRedis(func(g Gomega) {
			cns, err := n0.client().GetClusterNodes(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			replicaIDs := []string{}
			for _, cn := range cns {
				if strings.Contains(cn.Flags, "slave") {
					replicaIDs = append(replicaIDs, cn.ID)
				}
			}
			g.Expect(replicaIDs).To(ContainElement(oldID), "node-0 should list the stale extra as a replica")
		})

		_, err := extra.client().ResetToPristine(ctx)
		Expect(err).NotTo(HaveOccurred())
		forgetRedisNode(ctx, oldID, n0, n1, n2)
		meetRedis(ctx, n0, extra)
		waitRedisConverged(ctx, n0, n1, n2, extra)

		cns, err := n0.client().GetClusterNodes(ctx)
		Expect(err).NotTo(HaveOccurred())
		newID := extra.id(ctx)
		for _, cn := range cns {
			Expect(cn.ID).NotTo(Equal(oldID), "the old extra ID should be forgotten")
			if cn.ID == newID {
				Expect(cn.Flags).To(ContainSubstring("master"), "the reset extra should rejoin as a master")
			}
		}

		reshardAllRedis(ctx, n2, extra)
		expectRedisKeysReadable(ctx, n0, testKeys)
	}, NodeTimeout(specTimeout))

	// Recycling a drained node that Redis demoted to a replica (flushAndPersistNode). CLUSTER RESET
	// empties a replica's dataset in memory only; without a FLUSHALL recorded in the AOF the
	// restarted node reloads the stale keys and claims their slots.
	It("does not resurrect keys from the AOF after resetting a replica", func(ctx SpecContext) {
		n0, n1, n2 := startRedisServer("node-0"), startRedisServer("node-1"), startRedisServer("node-2")
		formRedisCluster(ctx, n0, n1, n2)
		writeRedisKeys(ctx, n0, testKeys)

		replica := startRedisServer("replica")
		meetRedis(ctx, n0, replica)
		waitRedisConverged(ctx, n0, n1, n2, replica)
		Expect(replica.client().ClusterReplicate(ctx, n0.id(ctx))).To(Succeed())
		eventuallyRedis(func(g Gomega) {
			st, err := replica.client().GetNodeState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(st.IsReplica).To(BeTrue())
			g.Expect(st.DBSize).To(BeNumerically(">", 0), "replica should be synced with keys")
		})

		forgetRedisNode(ctx, replica.id(ctx), n0, n1, n2)
		_, err := replica.client().ResetToPristine(ctx)
		Expect(err).NotTo(HaveOccurred())
		replica.restart()

		st := replica.state(ctx)
		Expect(st.Pristine()).To(BeTrue(),
			"no keys should be reloaded nor slots claimed after restart: %+v\nlog:\n%s", st, replica.log())
	}, NodeTimeout(specTimeout))

	// redkey-robin#169: an upgrade step of a persistent cluster resets a pod before it deletes it, and in between the
	// node answered clients as an empty primary that knows no other node (CLUSTERDOWN Hash slot not served).
	DescribeTable("resets and shuts down a recycled node without a client ever seeing it empty",
		func(ctx SpecContext, replica bool) {
			n0, n1, n2 := startRedisServer("node-0"), startRedisServer("node-1"), startRedisServer("node-2")
			formRedisCluster(ctx, n0, n1, n2)
			writeRedisKeys(ctx, n0, testKeys)
			target := startRedisServer("recycled")
			meetRedis(ctx, n0, target)
			waitRedisConverged(ctx, n0, n1, n2, target)
			if replica {
				Expect(target.client().ClusterReplicate(ctx, n0.id(ctx))).To(Succeed())
				eventuallyRedis(func(g Gomega) {
					st, err := target.client().GetNodeState(ctx)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(st.IsReplica && st.DBSize > 0).To(BeTrue(), "the replica should be synced")
				})
			}
			// The node is reset once the AOF of its full synchronization is written (see the spec below).
			eventuallyRedis(func(g Gomega) {
				info, err := goredis.NewClient(&goredis.Options{Addr: target.addr()}).Info(ctx, "persistence").Result()
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(info).To(ContainSubstring("aof_rewrite_in_progress:0"))
				g.Expect(info).To(ContainSubstring("aof_rewrite_scheduled:0"))
			})
			oldID := target.id(ctx)

			// A client that asks the node for its slot map and for a key as fast as it can, as a client that uses
			// it as its seed does. It counts the answers of a node that knows the cluster: a slot map and a MOVED.
			var answered, emptyAnswers atomic.Int64
			var firstEmpty atomic.Value
			watchCtx, stopWatch := context.WithCancel(ctx)
			watched := make(chan struct{})
			go func() {
				defer GinkgoRecover()
				defer close(watched)
				c := goredis.NewClient(&goredis.Options{Addr: target.addr(), MaxRetries: -1,
					DialTimeout: time.Second, ReadTimeout: time.Second})
				defer func() { _ = c.Close() }()
				for watchCtx.Err() == nil {
					// CLUSTER SLOTS, which redis-cli and many cluster clients still read the slot map with.
					slots, err := c.Do(watchCtx, "CLUSTER", "SLOTS").Slice()
					getErr := c.Get(watchCtx, "key:1").Err()
					empty := ""
					switch {
					case err == nil && len(slots) == 0:
						empty = "an empty CLUSTER SLOTS"
					case getErr != nil && strings.Contains(getErr.Error(), "CLUSTERDOWN"):
						empty = getErr.Error()
					}
					switch {
					case empty != "":
						emptyAnswers.Add(1)
						firstEmpty.CompareAndSwap(nil, empty)
					case err == nil && getErr != nil && strings.HasPrefix(getErr.Error(), "MOVED"):
						answered.Add(1)
					}
				}
			}()
			Eventually(answered.Load).Should(BeNumerically(">", 100))
			// Until the node knows the cluster is ok it answers CLUSTERDOWN, which is not what this looks for.
			emptyAnswers.Store(0)
			firstEmpty = atomic.Value{}

			incomplete, err := target.client().ResetToPristineAndShutdown(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(incomplete).NotTo(HaveOccurred())
			exited := make(chan error, 1)
			go func() { exited <- target.cmd.Wait() }()
			Eventually(exited).WithTimeout(10*time.Second).Should(Receive(), "the node did not shut down")
			target.cmd = nil
			time.Sleep(200 * time.Millisecond)
			stopWatch()
			<-watched
			Expect(emptyAnswers.Load()).To(BeZero(), "a client saw the reset node: %v", firstEmpty.Load())

			// The pod is recreated on its volume.
			target.start()
			st := target.state(ctx)
			Expect(st.Pristine()).To(BeTrue(), "the recreated node is not pristine: %+v\nlog:\n%s", st, target.log())
			Expect(st.ID).NotTo(Equal(oldID))
		},
		Entry("a replica", true, NodeTimeout(specTimeout)),
		Entry("a primary without slots", false, NodeTimeout(specTimeout)),
	)

	// node connects a Robin node to a running server, as initNodes does for a pod.
	node := func(ctx context.Context, s *redisServer) *redis.Node {
		GinkgoHelper()
		n := redis.NewNode(s.name, s.addr(), "")
		Expect(n.Init(ctx, 5, 200*time.Millisecond)).To(Succeed())
		DeferCleanup(n.Close)
		return n
	}

	// podZeroRecreated leaves node 0 as a pod that was recreated after a fault: a new empty node, with
	// no data nor nodes.conf as in an ephemeral pod, that was given the slots of the lost primary and has
	// not met the others yet.
	podZeroRecreated := func(ctx context.Context, n0 *redisServer, others ...*redisServer) {
		GinkgoHelper()
		oldID := n0.id(ctx)
		Expect(n0.cmd.Process.Kill()).To(Succeed())
		_ = n0.cmd.Wait()
		n0.cmd = nil
		Expect(os.RemoveAll(filepath.Join(n0.dir, "appendonlydir"))).To(Succeed())
		Expect(os.RemoveAll(filepath.Join(n0.dir, "nodes.conf"))).To(Succeed())
		n0.start()
		forgetRedisNode(ctx, oldID, others...)
		slots := make([]int, redisClusterSlots/3)
		for i := range slots {
			slots[i] = i
		}
		Expect(n0.client().ClusterAddSlots(ctx, slots...)).To(Succeed())
		st := n0.state(ctx)
		Expect(st.OwnsSlots).To(BeTrue())
		Expect(st.KnownNodes).To(Equal(1), "the recreated pod must not know the others yet")
	}

	// The scale-up reads the membership from the pods that were in the cluster. Pod 0 was lost while the
	// rebalance ran and its replacement owns slots before the gossip tells it who the others are; its
	// view alone would take every live primary, the new one with the slots it received included, for a
	// stale node and reset it with all its data.
	It("does not take the live primaries for stale nodes when pod 0 was recreated and owns slots", func(ctx SpecContext) {
		n0, n1, n2, n3 := startRedisServer("node-0"), startRedisServer("node-1"), startRedisServer("node-2"),
			startRedisServer("node-3")
		formRedisCluster(ctx, n0, n1, n2)
		writeRedisKeys(ctx, n0, testKeys)

		// The new primary of the scale-up has already received the slots of node 2, and its keys.
		meetRedis(ctx, n0, n3)
		waitRedisConverged(ctx, n0, n1, n2, n3)
		reshardAllRedis(ctx, n2, n3)
		Expect(n3.state(ctx).DBSize).To(BeNumerically(">", 0))

		podZeroRecreated(ctx, n0, n1, n2, n3)
		nodes := []*redis.Node{node(ctx, n0), node(ctx, n1), node(ctx, n2), node(ctx, n3)}

		stale, err := reconciler.FindStaleScaleUpNodes(ctx, nodes[:1], nodes[1:])
		Expect(err).NotTo(HaveOccurred())
		Expect(stale).To(HaveLen(3), "the view of the recreated pod alone makes every other node look stale")

		stale, err = reconciler.FindStaleScaleUpNodes(ctx, nodes[:3], nodes[3:])
		Expect(err).NotTo(HaveOccurred())
		Expect(stale).To(BeEmpty(), "the primary that received slots is listed by the pods that were in the cluster")
		Expect(n3.state(ctx).DBSize).To(BeNumerically(">", 0))
	}, NodeTimeout(specTimeout))

	// A new pod that remounted a retained volume is still found when pod 0 was recreated.
	It("finds a stale new pod when pod 0 was recreated and owns slots", func(ctx SpecContext) {
		primaries, extra := rollingUpgradeLeavesStaleExtra(ctx)
		n0, n1, n2 := primaries[0], primaries[1], primaries[2]
		extra.start()
		podZeroRecreated(ctx, n0, n1, n2)

		nodes := []*redis.Node{node(ctx, n0), node(ctx, n1), node(ctx, n2), node(ctx, extra)}
		stale, err := reconciler.FindStaleScaleUpNodes(ctx, nodes[:3], nodes[3:])
		Expect(err).NotTo(HaveOccurred())
		Expect(stale).To(HaveLen(1))
		Expect(stale[0].Node.Name).To(Equal("extra"))
		Expect(stale[0].State.Pristine()).To(BeFalse())
	}, NodeTimeout(specTimeout))
})
