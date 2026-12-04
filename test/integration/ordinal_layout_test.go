// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/inditextech/redkey-robin/internal/layout"
)

// The Rolling N+1 upgrade relies on the primaries being on ordinals 0..P-1 and the replicas of
// primary p on P+p*R+r. These specs swap roles with real failovers and check that the layout plan,
// applied with coordinated failovers and CLUSTER REPLICATE, restores that layout without losing a
// key. The slice index of each node plays the role of its pod ordinal.
var _ = Describe("Ordinal layout restore (integration, real Redis)", Label("redis"), func() {
	const (
		testKeys       = 300
		specTimeout    = 3 * time.Minute
		promoteTimeout = 15 * time.Second
		attachTimeout  = 30 * time.Second
	)

	BeforeEach(func() {
		requireRedisBinaries()
	})

	// startLayoutCluster starts primaries*(1+replicasPerPrimary) nodes in the canonical layout and
	// writes testKeys keys.
	startLayoutCluster := func(ctx context.Context, primaries, replicasPerPrimary int) []*redisServer {
		nodes := make([]*redisServer, primaries*(1+replicasPerPrimary))
		for o := range nodes {
			nodes[o] = startRedisServer(fmt.Sprintf("ordinal-%d", o))
		}
		formRedisCluster(ctx, nodes[:primaries]...)
		for _, n := range nodes[primaries:] {
			meetRedis(ctx, nodes[0], n)
		}
		waitRedisConverged(ctx, nodes...)
		for p := range primaries {
			primaryID := nodes[p].id(ctx)
			for _, j := range layout.ReplicaOrdinals(p, primaries, replicasPerPrimary) {
				Expect(nodes[j].client().ClusterReplicate(ctx, primaryID)).To(Succeed())
			}
		}
		eventuallyRedis(func(g Gomega) {
			for _, n := range nodes[primaries:] {
				g.Expect(n.client().ReplicaLinkUp(ctx)).To(BeTrue(), "%s replication link", n.name)
			}
		})
		writeRedisKeys(ctx, nodes[0], testKeys)
		return nodes
	}

	readLayout := func(ctx context.Context, g Gomega, nodes []*redisServer) map[int]layout.Node {
		m := make(map[int]layout.Node, len(nodes))
		for o, n := range nodes {
			self, err := layout.ReadNode(ctx, n.client())
			g.Expect(err).NotTo(HaveOccurred())
			m[o] = self
		}
		return m
	}

	// swapShard0 promotes ordinal 3, a replica of ordinal 0, with a coordinated failover, as a
	// Kubernetes node drain would, and waits until both nodes see their new roles.
	swapShard0 := func(ctx context.Context, nodes []*redisServer) {
		Expect(nodes[3].client().ClusterFailover(ctx)).To(Succeed())
		eventuallyRedis(func(g Gomega) {
			g.Expect(nodes[3].client().IsReplica(ctx)).To(BeFalse(), "%s should be a primary", nodes[3].name)
			g.Expect(nodes[0].client().IsReplica(ctx)).To(BeTrue(), "%s should be a replica", nodes[0].name)
		})
	}

	// restoreLayout plans and applies actions until the layout is canonical. A plan made while
	// gossip still spreads a failover can be transiently blocked; Robin then waits for the next
	// reconcile, and so does this loop.
	restoreLayout := func(ctx context.Context, nodes []*redisServer, primaries, replicasPerPrimary int) []layout.Action {
		var applied []layout.Action
		deadline := time.Now().Add(2 * time.Minute)
		for {
			plan := layout.PlanCanonical(readLayout(ctx, Default, nodes), primaries, replicasPerPrimary)
			if plan.Canonical {
				return applied
			}
			for _, a := range plan.Actions {
				c := nodes[a.Ordinal].client()
				switch a.Kind {
				case layout.ActionFailover:
					Expect(layout.Promote(ctx, c, promoteTimeout)).To(Succeed(), "%+v", a)
				case layout.ActionReplicate:
					Expect(layout.Attach(ctx, c, a.TargetID, attachTimeout)).To(Succeed(), "%+v", a)
				}
				applied = append(applied, a)
			}
			Expect(time.Now().Before(deadline)).To(BeTrue(),
				"layout not canonical after %+v (last plan blocked: %q)", applied, plan.Blocked)
			time.Sleep(time.Second)
		}
	}

	expectCanonical := func(ctx context.Context, nodes []*redisServer, primaries, replicasPerPrimary int) {
		eventuallyRedis(func(g Gomega) {
			g.Expect(layout.IsCanonical(readLayout(ctx, g, nodes), primaries, replicasPerPrimary)).To(BeTrue())
		})
		expectRedisKeysReadable(ctx, nodes[0], testKeys)
	}

	It("restores a primary swapped with its replica", func(ctx SpecContext) {
		nodes := startLayoutCluster(ctx, 3, 1)
		swapShard0(ctx, nodes)

		applied := restoreLayout(ctx, nodes, 3, 1)
		Expect(applied).NotTo(BeEmpty())
		Expect(applied[0].Kind).To(Equal(layout.ActionFailover))
		Expect(applied[0].Ordinal).To(Equal(0))
		expectCanonical(ctx, nodes, 3, 1)
	}, NodeTimeout(specTimeout))

	It("restores a primary whose second replica was promoted", func(ctx SpecContext) {
		nodes := startLayoutCluster(ctx, 2, 2)
		swapShard0(ctx, nodes)

		restoreLayout(ctx, nodes, 2, 2)
		expectCanonical(ctx, nodes, 2, 2)
	}, NodeTimeout(specTimeout))

	It("restores a primary ordinal that replicates another shard", func(ctx SpecContext) {
		nodes := startLayoutCluster(ctx, 3, 1)
		swapShard0(ctx, nodes)
		// Ordinal 0, now a replica of ordinal 3, moves to the shard of ordinal 1: no primary ordinal
		// can take over shard 0 with a single failover anymore.
		Expect(nodes[0].client().ClusterReplicate(ctx, nodes[1].id(ctx))).To(Succeed())
		eventuallyRedis(func(g Gomega) {
			self, err := layout.ReadNode(ctx, nodes[0].client())
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(self.MasterID).To(Equal(nodes[1].id(ctx)))
		})

		applied := restoreLayout(ctx, nodes, 3, 1)
		Expect(applied).NotTo(BeEmpty())
		Expect(applied[0]).To(Equal(layout.Action{
			Kind: layout.ActionReplicate, Ordinal: 0, TargetID: nodes[3].id(ctx), Reason: applied[0].Reason,
		}))
		expectCanonical(ctx, nodes, 3, 1)
	}, NodeTimeout(specTimeout))

	// An ephemeral pod recreated after its replica took over rejoins as an empty primary with a new
	// ID. The upgrade gives it its shard back by attaching it to that replica and failing over.
	It("gives the shard back to a primary that rejoined empty", func(ctx SpecContext) {
		nodes := startLayoutCluster(ctx, 3, 1)
		swapShard0(ctx, nodes)
		oldID := nodes[0].id(ctx)
		_, err := nodes[0].client().ResetToPristine(ctx)
		Expect(err).NotTo(HaveOccurred())
		forgetRedisNode(ctx, oldID, nodes[1:]...)
		meetRedis(ctx, nodes[1], nodes[0])
		waitRedisConverged(ctx, nodes...)

		reclaim := func() (layout.Action, bool) {
			self, err := layout.ReadNode(ctx, nodes[0].client())
			Expect(err).NotTo(HaveOccurred())
			own, err := layout.ReadNode(ctx, nodes[3].client())
			Expect(err).NotTo(HaveOccurred())
			return layout.ReclaimAction(0, self, []layout.Node{own})
		}

		action, ok := reclaim()
		Expect(ok).To(BeTrue())
		Expect(action.Kind).To(Equal(layout.ActionReplicate))
		Expect(layout.Attach(ctx, nodes[0].client(), action.TargetID, attachTimeout)).To(Succeed())

		action, ok = reclaim()
		Expect(ok).To(BeTrue())
		Expect(action.Kind).To(Equal(layout.ActionFailover))
		Expect(layout.Promote(ctx, nodes[0].client(), promoteTimeout)).To(Succeed())

		_, ok = reclaim()
		Expect(ok).To(BeFalse(), "ordinal 0 should serve its shard again")
		expectCanonical(ctx, nodes, 3, 1)
	}, NodeTimeout(specTimeout))
})
