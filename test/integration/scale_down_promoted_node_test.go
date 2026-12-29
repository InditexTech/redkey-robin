// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	goredis "github.com/redis/go-redis/v9"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// A scale-down of an ephemeral cluster planned to remove a replica, which took its shard over while the removal was
// running. Robin forgot it and shut it down with its slots, and then forgot it as a dead primary whose replica it did
// not find, moving that replica elsewhere: the only copy of the shard was flushed (redkey-robin#246).
var _ = Describe("Removing a node that took a shard over (real Redis, ephemeral)", Label("redis"), func() {
	const keys = 1000

	node := func(ctx context.Context, s *redisServer, flags string) *redis.Node {
		GinkgoHelper()
		n := redis.NewNode(s.name, s.addr(), "")
		n.ID, n.Flags = s.id(ctx), flags
		DeferCleanup(n.Close)
		return n
	}

	// shard starts three primaries and replicas of the second one, with keys written and copied.
	shard := func(ctx context.Context, replicas ...*redisServer) (a, b, c *redisServer) {
		GinkgoHelper()
		a, b, c = startUpgradeServer("a", true), startUpgradeServer("b", true), startUpgradeServer("c", true)
		formRedisCluster(ctx, a, b, c)
		for _, r := range replicas {
			meetRedis(ctx, a, r)
		}
		waitRedisConverged(ctx, append([]*redisServer{a, b, c}, replicas...)...)
		for _, r := range replicas {
			Expect(r.client().ClusterReplicate(ctx, b.id(ctx))).To(Succeed())
		}
		writeRedisKeys(ctx, a, keys)
		for _, r := range replicas {
			eventuallyRedis(func(g Gomega) {
				g.Expect(masterReplOffset(ctx, r)).To(Equal(masterReplOffset(ctx, b)))
				link, err := r.client().GetReplicaLink(ctx)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(link.LinkUp && !link.Syncing).To(BeTrue())
			})
		}
		return a, b, c
	}

	It("does not remove it, and every key stays", func(ctx SpecContext) {
		requireRedisBinaries()
		removed := startUpgradeServer("removed", true)
		a, b, c := shard(ctx, removed)
		keep := []*redis.Node{node(ctx, a, "master"), node(ctx, c, "master")}
		// The plan saw it as a replica.
		remove := []*redis.Node{node(ctx, removed, "slave")}

		Expect(b.cmd.Process.Kill()).To(Succeed())
		_ = b.cmd.Wait()
		b.cmd = nil
		eventuallyRedis(func(g Gomega) {
			g.Expect(removed.state(ctx).IsReplica).To(BeFalse(), "the replica has not been elected yet")
		})

		cr := reconciler.NewClusterReconciler(k8sClient, clusterName, testNamespace, config.NewRuntimeConfig())
		Expect(cr.RemoveNodesForTest(ctx, keep, remove)).NotTo(Succeed())

		st, err := removed.client().GetSelfState(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(st.Slots).To(BeNumerically(">", 0))
		for _, s := range []*redisServer{a, c} {
			_, ok := knows(viewOf(ctx, s), st.ID)
			Expect(ok).To(BeTrue(), "%s forgot it", s.name)
		}
		expectRedisKeysReadable(ctx, a, keys)
	})

	It("takes a forgotten primary over with its replica, which no other node shows as such", func(ctx SpecContext) {
		requireRedisBinaries()
		// Redis must not elect the replica: what is tested is what Robin does.
		replica := startUpgradeServer("replica", true, "cluster-replica-no-failover yes")
		a, b, c := shard(ctx, replica)
		primaryID := b.id(ctx)

		By("giving the primary an address that no pod has, and forgetting it in the other primaries")
		Expect(b.client().ConfigSet(ctx, "cluster-announce-ip", "192.0.2.1")).To(Succeed())
		eventuallyRedis(func(g Gomega) {
			for _, s := range []*redisServer{a, c, replica} {
				n, ok := knows(viewOf(ctx, s), primaryID)
				g.Expect(ok).To(BeTrue())
				g.Expect(n.IP).To(Equal("192.0.2.1"), "%s has not heard of the new address", s.name)
			}
		})
		Expect(b.cmd.Process.Kill()).To(Succeed())
		_ = b.cmd.Wait()
		b.cmd = nil
		for _, s := range []*redisServer{a, c} {
			Expect(s.client().ClusterForget(ctx, primaryID)).To(Succeed())
		}
		n, ok := knows(viewOf(ctx, a), replica.id(ctx))
		Expect(ok).To(BeTrue())
		Expect(n.Primary).To(Equal("-"), "the replica is no longer shown with its primary")

		By("healing")
		healEphemeral(ctx, a, c, replica)

		eventuallyRedis(func(g Gomega) {
			st, err := replica.client().GetSelfState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(st.Master && st.Slots > 0).To(BeTrue(), "the replica did not take the shard over")
		})
		expectRedisKeysReadable(ctx, a, keys)
	})

	It("removes replicas with the automatic failover off and leaves the others as they were", func(ctx SpecContext) {
		requireRedisBinaries()
		kept, removed := startUpgradeServer("kept", true), startUpgradeServer("removed", true)
		a, b, c := shard(ctx, kept, removed)
		keep := []*redis.Node{node(ctx, a, "master"), node(ctx, b, "master"), node(ctx, c, "master"),
			node(ctx, kept, "slave")}
		runtime := config.NewRuntimeConfig()
		runtime.SetFromRobinConfig(&redisv1.RobinConfig{
			Cluster: &redisv1.RobinConfigCluster{ClusterMeetWaitSeconds: new(int)},
		})

		cr := reconciler.NewClusterReconciler(k8sClient, clusterName, testNamespace, runtime)
		Expect(cr.RemoveNodesForTest(ctx, keep, []*redis.Node{node(ctx, removed, "slave")})).To(Succeed())

		Eventually(removed.cmd.Wait).Should(Succeed())
		removed.cmd = nil
		for _, s := range []*redisServer{a, b, c, kept} {
			client := goredis.NewClient(&goredis.Options{Addr: s.addr()})
			DeferCleanup(client.Close)
			values, err := client.ConfigGet(ctx, redis.NoFailoverParam).Result()
			Expect(err).NotTo(HaveOccurred())
			Expect(values[redis.NoFailoverParam]).To(Equal("no"), "%s was left without automatic failover", s.name)
		}
		expectRedisKeysReadable(ctx, a, keys)
	})
})
