// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"fmt"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	goredis "github.com/redis/go-redis/v9"

	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// A replica that is pointed at another primary keeps the dataset and the replication offset of what it was until the
// full synchronization has loaded. If that primary dies meanwhile, Redis ranks the replicas of its shard by offset,
// which means nothing across replication streams, and elects the one that holds another shard; the real replicas then
// synchronize from it and flush their copy (redkey-robin#228). These specs pin, against real Redis, that
// ClusterReplicateGuarded keeps such a replica from winning that election, and that ReleaseFailover gives it back its
// failover once it has synced.
var _ = Describe("A replica pointed at another shard's primary (real Redis)", Label("redis"), func() {
	const testKeys = 1500

	failoverSetting := func(ctx context.Context, s *redisServer) string {
		GinkgoHelper()
		c := goredis.NewClient(&goredis.Options{Addr: s.addr()})
		defer func() { _ = c.Close() }()
		values, err := c.ConfigGet(ctx, redis.NoFailoverParam).Result()
		Expect(err).NotTo(HaveOccurred())
		return values[redis.NoFailoverParam]
	}

	linkUp := func(ctx context.Context, s *redisServer) bool {
		GinkgoHelper()
		link, err := s.client().GetReplicaLink(ctx)
		Expect(err).NotTo(HaveOccurred())
		return link.LinkUp
	}

	// writeToShard adds n keys that live in the slots of the primary s, so that its replication offset grows past the
	// one of the other shards.
	writeToShard := func(ctx context.Context, s *redisServer, from, to, n int) {
		GinkgoHelper()
		c := goredis.NewClient(&goredis.Options{Addr: s.addr()})
		defer func() { _ = c.Close() }()
		written := 0
		for i := 0; written < n; i++ {
			key := fmt.Sprintf("shard-%s-%d", s.name, i)
			slot, err := c.ClusterKeySlot(ctx, key).Result()
			Expect(err).NotTo(HaveOccurred())
			if int(slot) < from || int(slot) >= to {
				continue
			}
			Expect(c.Set(ctx, key, i, 0).Err()).To(Succeed())
			written++
		}
	}

	It("does not win the election of the shard that it was pointed at, so the real replicas keep their copy",
		func(ctx SpecContext) {
			requireRedisBinaries()
			a, b, c := startUpgradeServer("a", true), startUpgradeServer("b", true), startUpgradeServer("c", true)
			realReplica, other := startUpgradeServer("real-replica", true), startUpgradeServer("other", true)
			formRedisCluster(ctx, a, b, c)
			meetRedis(ctx, a, realReplica)
			meetRedis(ctx, a, other)
			waitRedisConverged(ctx, a, b, c, realReplica, other)
			Expect(realReplica.client().ClusterReplicate(ctx, a.id(ctx))).To(Succeed())
			Expect(other.client().ClusterReplicate(ctx, b.id(ctx))).To(Succeed())
			writeRedisKeys(ctx, a, testKeys)
			// b is the shard with the most writes: its replica has the highest offset of the cluster.
			writeToShard(ctx, b, redisClusterSlots/3, 2*redisClusterSlots/3, 4000)
			eventuallyRedis(func(g Gomega) {
				g.Expect(linkUp(ctx, realReplica)).To(BeTrue())
				g.Expect(linkUp(ctx, other)).To(BeTrue())
				g.Expect(masterReplOffset(ctx, other)).To(BeNumerically(">", masterReplOffset(ctx, realReplica)),
					"the replica of the other shard must outrank the real one for the spec to mean something")
			})

			// a never starts the transfer that the new replica asks for, like a primary that dies while it waits to.
			Expect(a.client().ConfigSet(ctx, "repl-diskless-sync-delay", "600")).To(Succeed())
			Expect(other.client().ClusterReplicateGuarded(ctx, a.id(ctx))).To(Succeed())
			Expect(failoverSetting(ctx, other)).To(Equal("yes"),
				"a replica that holds data must be pointed with the failover off")
			Expect(linkUp(ctx, other)).To(BeFalse())

			Expect(a.cmd.Process.Kill()).To(Succeed())
			_ = a.cmd.Wait()
			a.cmd = nil

			eventuallyRedis(func(g Gomega) {
				g.Expect(realReplica.state(ctx).IsReplica).To(BeFalse(), "the real replica of the shard takes it over")
			})
			Expect(other.state(ctx).IsReplica).To(BeTrue(), "the replica of the other shard stayed a replica")
			Expect(realReplica.state(ctx).DBSize).To(BeNumerically(">", 0), "the real replica kept its copy")
			expectRedisKeysReadable(ctx, b, testKeys)
		})

	It("turns the failover back on once the replica has synced; a node with nothing to protect keeps it",
		func(ctx SpecContext) {
			requireRedisBinaries()
			a, b := startUpgradeServer("a", true), startUpgradeServer("b", true)
			replicaOfB, fresh := startUpgradeServer("replica-of-b", true), startUpgradeServer("fresh", true)
			formRedisCluster(ctx, a, b)
			meetRedis(ctx, a, replicaOfB)
			meetRedis(ctx, a, fresh)
			waitRedisConverged(ctx, a, b, replicaOfB, fresh)
			Expect(replicaOfB.client().ClusterReplicate(ctx, b.id(ctx))).To(Succeed())
			writeRedisKeys(ctx, a, testKeys)
			eventuallyRedis(func(g Gomega) { g.Expect(linkUp(ctx, replicaOfB)).To(BeTrue()) })

			// Nothing to protect: a node that has never replicated nor been written to.
			Expect(fresh.client().ClusterReplicateGuarded(ctx, a.id(ctx))).To(Succeed())
			Expect(failoverSetting(ctx, fresh)).To(Equal("no"))

			// a waits repl-diskless-sync-delay (5 s) before the transfer, so the replica has not loaded it yet.
			Expect(replicaOfB.client().ClusterReplicateGuarded(ctx, a.id(ctx))).To(Succeed())
			Expect(failoverSetting(ctx, replicaOfB)).To(Equal("yes"))
			released, err := replicaOfB.client().ReleaseFailover(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(released).To(BeFalse(), "a replica that has not synced keeps the failover off")
			Expect(failoverSetting(ctx, replicaOfB)).To(Equal("yes"))

			eventuallyRedis(func(g Gomega) {
				released, err := replicaOfB.client().ReleaseFailover(ctx)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(released).To(BeTrue(), "the replica has synced")
			})
			Expect(failoverSetting(ctx, replicaOfB)).To(Equal("no"))
			released, err = replicaOfB.client().ReleaseFailover(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(released).To(BeFalse(), "nothing left to release")
		})

	It("turns the failover back on in a node that was pointed with it off and then promoted by a failover",
		func(ctx SpecContext) {
			requireRedisBinaries()
			a, b := startUpgradeServer("a", true), startUpgradeServer("b", true)
			surplus := startUpgradeServer("surplus", true)
			formRedisCluster(ctx, a, b)
			meetRedis(ctx, a, surplus)
			waitRedisConverged(ctx, a, b, surplus)
			Expect(surplus.client().ClusterReplicate(ctx, b.id(ctx))).To(Succeed())
			writeRedisKeys(ctx, a, testKeys)
			eventuallyRedis(func(g Gomega) { g.Expect(linkUp(ctx, surplus)).To(BeTrue()) })

			// The attach of a scale-down hands the shard of a primary that is going away to a surplus replica, which
			// is failed over once it has synced: it is a primary that carries the setting.
			Expect(surplus.client().ClusterReplicateGuarded(ctx, a.id(ctx))).To(Succeed())
			eventuallyRedis(func(g Gomega) { g.Expect(linkUp(ctx, surplus)).To(BeTrue()) })
			Expect(surplus.client().ClusterFailover(ctx)).To(Succeed())
			eventuallyRedis(func(g Gomega) {
				g.Expect(surplus.state(ctx).IsReplica).To(BeFalse(), "the failover did not promote the node")
			})
			Expect(failoverSetting(ctx, surplus)).To(Equal("yes"), "a failover does not turn the setting off by itself")
			eventuallyRedis(func(g Gomega) {
				cns, err := b.client().GetClusterNodes(ctx)
				g.Expect(err).NotTo(HaveOccurred())
				for _, cn := range cns {
					if cn.ID == surplus.id(ctx) {
						g.Expect(cn.Flags).To(ContainSubstring("nofailover"), "Redis publishes the setting to the other nodes")
					}
				}
			})

			released, err := surplus.client().ReleaseFailover(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(released).To(BeTrue(), "a primary carries nothing to protect")
			Expect(failoverSetting(ctx, surplus)).To(Equal("no"))
			eventuallyRedis(func(g Gomega) {
				cns, err := b.client().GetClusterNodes(ctx)
				g.Expect(err).NotTo(HaveOccurred())
				for _, cn := range cns {
					if cn.ID == surplus.id(ctx) {
						g.Expect(cn.Flags).NotTo(ContainSubstring("nofailover"))
					}
				}
			})
		})

	// The nodes that carry the setting are the ones that the sweep has to ask, and their flag, `nofailover`, contains
	// "fail": taken for a failing node they were skipped for good and the topology check of the chaos framework failed
	// in four jobs of run 52144523785 (redkey-robin#233). Every node of the specs has the address 127.0.0.1, so the
	// report lists only the nodes that carry the flag, as it does with the IP of each pod.
	It("is asked by the sweep of the health cycle for the nodes whose nofailover flag the seed sees",
		func(ctx SpecContext) {
			requireRedisBinaries()
			a, b := startUpgradeServer("a", true), startUpgradeServer("b", true)
			replicaOfB, surplus := startUpgradeServer("replica-of-b", true), startUpgradeServer("surplus", true)
			formRedisCluster(ctx, a, b)
			meetRedis(ctx, a, replicaOfB)
			meetRedis(ctx, a, surplus)
			waitRedisConverged(ctx, a, b, replicaOfB, surplus)
			Expect(replicaOfB.client().ClusterReplicate(ctx, b.id(ctx))).To(Succeed())
			Expect(surplus.client().ClusterReplicate(ctx, b.id(ctx))).To(Succeed())
			writeRedisKeys(ctx, a, testKeys)
			eventuallyRedis(func(g Gomega) {
				g.Expect(linkUp(ctx, replicaOfB)).To(BeTrue())
				g.Expect(linkUp(ctx, surplus)).To(BeTrue())
			})

			// One replica is pointed at a, and the other is pointed there and promoted by a failover once it has synced.
			Expect(replicaOfB.client().ClusterReplicateGuarded(ctx, a.id(ctx))).To(Succeed())
			Expect(surplus.client().ClusterReplicateGuarded(ctx, a.id(ctx))).To(Succeed())
			eventuallyRedis(func(g Gomega) { g.Expect(linkUp(ctx, surplus)).To(BeTrue()) })
			Expect(surplus.client().ClusterFailover(ctx)).To(Succeed())
			eventuallyRedis(func(g Gomega) {
				g.Expect(surplus.state(ctx).IsReplica).To(BeFalse(), "the failover did not promote the node")
			})

			nodes := []health.Node{{Name: "replica-of-b", Addr: replicaOfB.addr()}, {Name: "surplus", Addr: surplus.addr()}}
			carriers := func(g Gomega) *health.Report {
				cns, err := a.client().GetClusterNodes(ctx)
				g.Expect(err).NotTo(HaveOccurred())
				var flagged []redis.ClusterNode
				for _, cn := range cns {
					if strings.Contains(cn.Flags, "nofailover") {
						flagged = append(flagged, cn)
					}
				}
				g.Expect(flagged).NotTo(BeEmpty(), "the seed does not see the flag yet")
				return &health.Report{ClusterNodes: flagged}
			}
			eventuallyRedis(func(g Gomega) {
				reconciler.ReleaseFailoverForTest(ctx, nodes, carriers(g))
				g.Expect(failoverSetting(ctx, surplus)).To(Equal("no"), "the primary that the failover promoted")
				g.Expect(failoverSetting(ctx, replicaOfB)).To(Equal("no"), "the replica, once it has synced")
			})
		})
})
