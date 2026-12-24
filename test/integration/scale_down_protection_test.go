// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// A scale-down removes the replicas on the pods that the shrink deletes, and some of them are the only replica of a
// kept primary. Until another pod is attached and has synced, removing it leaves the primary without a copy, and an
// ephemeral primary that is lost then takes its slots with it (redkey-robin#224). These specs pin, against real Redis,
// what PrimariesWithoutSyncedReplicas, the check that holds the removal back, has to see.
var _ = Describe("Kept shards of a scale-down without a synced replica (real Redis)", Label("redis"), func() {
	const testKeys = 2000

	node := func(ctx context.Context, s *redisServer) *redis.Node {
		GinkgoHelper()
		n := redis.NewNode(s.name, s.addr(), "")
		Expect(n.Init(ctx, 5, 200*time.Millisecond)).To(Succeed())
		DeferCleanup(n.Close)
		return n
	}
	names := func(nodes []*redis.Node) []string {
		out := make([]string, 0, len(nodes))
		for _, n := range nodes {
			out = append(out, n.Name)
		}
		return out
	}

	It("reports a kept primary whose only synced replica is on a pod that the shrink deletes, until a kept pod has synced",
		func(ctx SpecContext) {
			requireRedisBinaries()
			a, b := startUpgradeServer("a", true), startUpgradeServer("b", true)
			keptOfA := startUpgradeServer("kept-of-a", true)
			deletedOfB := startUpgradeServer("deleted-of-b", true)
			spare := startUpgradeServer("spare", true) // a drained primary that stays as a pod
			formRedisCluster(ctx, a, b)
			for _, s := range []*redisServer{keptOfA, deletedOfB, spare} {
				meetRedis(ctx, a, s)
			}
			waitRedisConverged(ctx, a, b, keptOfA, deletedOfB, spare)
			Expect(keptOfA.client().ClusterReplicate(ctx, a.id(ctx))).To(Succeed())
			Expect(deletedOfB.client().ClusterReplicate(ctx, b.id(ctx))).To(Succeed())
			writeRedisKeys(ctx, a, testKeys)

			primaries := []*redis.Node{node(ctx, a), node(ctx, b)}
			keptReplicas := []*redis.Node{node(ctx, keptOfA), node(ctx, spare)}

			// b has a synced replica, but not on a kept pod: the pod that holds its copy is the one that goes.
			eventuallyRedis(func(g Gomega) {
				short, err := reconciler.PrimariesWithoutSyncedReplicas(ctx, primaries, keptReplicas, 1)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(names(short)).To(Equal([]string{"b"}), "only the primary with no synced replica on a kept pod")
			})

			// The kept pod is attached to b, and the check passes once it has synced.
			Expect(spare.client().ClusterReplicate(ctx, b.id(ctx))).To(Succeed())
			eventuallyRedis(func(g Gomega) {
				short, err := reconciler.PrimariesWithoutSyncedReplicas(ctx, primaries, keptReplicas, 1)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(short).To(BeEmpty())
			})
			expectRedisKeysReadable(ctx, a, testKeys)
		})
})
