// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// A fault in the middle of the from-scratch formation of the fast-scaling path can leave one pod with every slot (its
// peer was lost and cluster fix gave the slots to the only owner) and the other as an empty primary. assignSlots then
// asks the empty one for slots that the other owns, Redis refuses ("already busy"), and no ghost explains it, so the
// formation retried for ever (redkey-robin#225, run 51421631852). These specs run formCluster against real Redis.
var _ = Describe("Cluster formation with every slot on one node (real Redis)", Label("redis"), func() {
	node := func(ctx context.Context, s *redisServer) *redis.Node {
		GinkgoHelper()
		n := redis.NewNode(s.name, s.addr(), "")
		Expect(n.Init(ctx, 5, 200*time.Millisecond)).To(Succeed())
		DeferCleanup(n.Close)
		return n
	}

	It("finishes the formation when a live node owns the slots of the other primary", func(ctx SpecContext) {
		requireRedisBinaries()
		a, b := startUpgradeServer("a", true), startUpgradeServer("b", true)
		all := make([]int, redisClusterSlots)
		for i := range all {
			all[i] = i
		}
		Expect(a.client().ClusterAddSlots(ctx, all...)).To(Succeed())
		meetRedis(ctx, a, b)
		waitRedisConverged(ctx, a, b)
		eventuallyRedis(func(g Gomega) {
			info, err := a.client().GetClusterInfo(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(info.State).To(Equal("ok"))
		})

		cr := reconciler.NewClusterReconciler(k8sClient, clusterName, testNamespace, config.NewRuntimeConfig())
		cfg := &redisv1.RedkeyConfig{Spec: redisv1.RedkeyConfigSpec{Primaries: 2, ReplicasPerPrimary: 0, Ephemeral: true}}
		nodes := []*redis.Node{node(ctx, a), node(ctx, b)}

		formed := cr.FormClusterForTest(ctx, cfg, nodes)
		Expect(formed).To(BeTrue(), "the formation does not insist on slots that a live node owns")

		// Nothing was assigned: the slots stay where they are for the health reconciler to rebalance.
		stateB, err := b.client().GetSelfState(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(stateB.Slots).To(BeZero())
		stateA, err := a.client().GetSelfState(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(stateA.Slots).To(Equal(redisClusterSlots))
	})
})
