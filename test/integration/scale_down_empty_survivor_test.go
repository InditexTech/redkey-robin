// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// planScaleDown keeps a surviving primary without slots when too few survivors own slots (Robin#116),
// and the drain of the dropped primaries must then move their slots onto it. These specs pin the
// Redis behavior that relies on: the weighted rebalance of the drain gives slots to an empty primary.
var _ = Describe("Scale-down drain onto a surviving primary without slots (real Redis)", Label("redis"), func() {
	ctx := context.Background()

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
})
