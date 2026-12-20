// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/inditextech/redkey-robin/internal/redis"
)

// planScaleDown keeps a surviving primary without slots when too few survivors own slots (Robin#116),
// and the drain of the dropped primaries must then move their slots onto it. These specs pin the
// Redis behavior that relies on: the weighted rebalance of the drain gives slots to an empty primary.
var _ = Describe("Scale-down drain onto a surviving primary without slots (real Redis)", Label("redis"), func() {
	ctx := context.Background()

	// slotRanges returns the slot ranges of the primaries that own slots, by node ID, as node sees the cluster.
	slotRanges := func(ctx context.Context, node *redisServer) map[string]string {
		GinkgoHelper()
		nodes, err := node.client().GetClusterNodes(ctx)
		Expect(err).NotTo(HaveOccurred())
		out := map[string]string{}
		for _, n := range nodes {
			if redis.OwnsSlots(n.Slots) {
				out[n.ID] = n.Slots
			}
		}
		return out
	}

	It("moves the slots of the dropped primaries onto a surviving primary that owns none, keeping the data", func() {
		requireRedisBinaries()
		a := startUpgradeServer("a", true)
		b := startUpgradeServer("b", true)
		c := startUpgradeServer("c", true)
		empty := startUpgradeServer("empty", true)
		formRedisCluster(ctx, a, b, c)
		meetRedis(ctx, a, empty)
		waitRedisConverged(ctx, a, b, c, empty)
		writeRedisKeys(ctx, a, asmKeys)

		emptyState, err := empty.client().GetSelfState(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(emptyState.Master).To(BeTrue())
		Expect(emptyState.Slots).To(BeZero(), "the primary that survives starts without slots")

		// Four primaries to two: a (with slots) and the empty primary are kept, b and c are dropped.
		weights := map[string]int{a.id(ctx): 1, empty.id(ctx): 1, b.id(ctx): 0, c.id(ctx): 0}
		eventuallyRedis(func(g Gomega) {
			cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			_, err := a.client().ClusterRebalanceWithWeights(cctx, weights)
			g.Expect(err).NotTo(HaveOccurred())
			for _, dropped := range []*redisServer{b, c} {
				st, err := dropped.client().GetSelfState(ctx)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(st.Slots).To(BeZero(), "%s still owns slots", dropped.name)
			}
		})

		total := 0
		for _, kept := range []*redisServer{a, empty} {
			st, err := kept.client().GetSelfState(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(st.Slots).To(BeNumerically(">", 0), "%s received no slots", kept.name)
			total += st.Slots
		}
		Expect(total).To(Equal(redisClusterSlots), "every slot is owned by a kept primary")
		expectRedisKeysReadable(ctx, a, asmKeys)
	})

	// redkey-robin#148: with replicas, a shard whose pods are all on removed ordinals is not drained onto the surviving
	// primary without slots: that primary becomes a replica of it, and a coordinated failover hands it the shard. No
	// slot moves, so every shard keeps its range, and the old primary is left a replica that the scale-down removes.
	It("hands a whole shard to a surviving primary without slots by replication, keeping every slot range", func() {
		requireRedisBinaries()
		a := startUpgradeServer("a", true)
		b := startUpgradeServer("b", true)
		removed := startUpgradeServer("removed", true)
		empty := startUpgradeServer("empty", true)
		formRedisCluster(ctx, a, b, removed)
		meetRedis(ctx, a, empty)
		waitRedisConverged(ctx, a, b, removed, empty)
		writeRedisKeys(ctx, a, asmKeys)

		before := slotRanges(ctx, a)
		removedID, emptyID := removed.id(ctx), empty.id(ctx)

		Expect(empty.client().ClusterReplicate(ctx, removedID)).To(Succeed())
		eventuallyRedis(func(g Gomega) {
			st, err := empty.client().GetSelfState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(st.LinkUp && !st.Syncing).To(BeTrue(), "the replica has not finished its sync")
		})
		Expect(empty.client().ClusterFailover(ctx)).To(Succeed())
		eventuallyRedis(func(g Gomega) {
			st, err := empty.client().GetSelfState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(st.Master && st.Slots > 0).To(BeTrue(), "the coordinated failover did not complete")
			old, err := removed.client().GetSelfState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(old.Master).To(BeFalse())
			g.Expect(old.MasterID).To(Equal(emptyID), "the old primary must follow the pod that took its shard")
		})
		waitRedisConverged(ctx, a, b, removed, empty)

		after := slotRanges(ctx, a)
		Expect(after).To(HaveLen(3))
		Expect(after[emptyID]).To(Equal(before[removedID]), "the shard keeps its range on the pod that took it")
		for _, kept := range []*redisServer{a, b} {
			id := kept.id(ctx)
			Expect(after[id]).To(Equal(before[id]), "the range of %s changed", kept.name)
		}
		expectRedisKeysReadable(ctx, a, asmKeys)
	})

	// redkey-robin#195: the same hand-over when no pod came back empty. A replica that its shard does not need (the shard
	// keeps more pods than the replicas per primary ask for) is made a replica of the shard that has no pod on a surviving
	// ordinal, and a coordinated failover hands the shard to it. No slot moves, and the shard that gave the replica is
	// left with the ones that it keeps.
	It("hands a whole shard to a surplus replica of another shard by replication, keeping every slot range", func() {
		requireRedisBinaries()
		a := startUpgradeServer("a", true)
		b := startUpgradeServer("b", true)
		removed := startUpgradeServer("removed", true)
		spare := startUpgradeServer("spare", true)
		formRedisCluster(ctx, a, b, removed)
		meetRedis(ctx, a, spare)
		waitRedisConverged(ctx, a, b, removed, spare)
		aID, removedID, spareID := a.id(ctx), removed.id(ctx), spare.id(ctx)

		syncedReplicaOf := func(g Gomega, id string) {
			st, err := spare.client().GetSelfState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(st.MasterID).To(Equal(id))
			g.Expect(st.LinkUp && !st.Syncing).To(BeTrue(), "the replica has not finished its sync")
		}
		Expect(spare.client().ClusterReplicate(ctx, aID)).To(Succeed())
		eventuallyRedis(func(g Gomega) { syncedReplicaOf(g, aID) })
		writeRedisKeys(ctx, a, asmKeys)
		before := slotRanges(ctx, a)

		Expect(spare.client().ClusterReplicate(ctx, removedID)).To(Succeed())
		eventuallyRedis(func(g Gomega) { syncedReplicaOf(g, removedID) })
		Expect(spare.client().ClusterFailover(ctx)).To(Succeed())
		eventuallyRedis(func(g Gomega) {
			st, err := spare.client().GetSelfState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(st.Master && st.Slots > 0).To(BeTrue(), "the coordinated failover did not complete")
			old, err := removed.client().GetSelfState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(old.Master).To(BeFalse())
			g.Expect(old.MasterID).To(Equal(spareID), "the old primary must follow the pod that took its shard")
		})
		waitRedisConverged(ctx, a, b, removed, spare)

		after := slotRanges(ctx, a)
		Expect(after).To(HaveLen(3))
		Expect(after[spareID]).To(Equal(before[removedID]), "the shard keeps its range on the pod that took it")
		for _, kept := range []*redisServer{a, b} {
			id := kept.id(ctx)
			Expect(after[id]).To(Equal(before[id]), "the range of %s changed", kept.name)
		}
		expectRedisKeysReadable(ctx, a, asmKeys)
	})
})
