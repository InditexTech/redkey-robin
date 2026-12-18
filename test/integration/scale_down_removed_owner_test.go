// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// A scale-down of a persistent cluster without replicas completed while the primary that it was draining still owned
// slots: its pod was being deleted, so Robin did not count it, and cluster_state was still ok because its peers had not
// flagged it yet. The StatefulSet was shrunk and the slots stayed on a node that never came back (redkey-robin#144).
// These specs pin, against real Redis, what UnservedSlotOwners has to see in that state.
var _ = Describe("Slots left on a primary that a scale-down removes (integration, real Redis)", Label("redis"), func() {
	const (
		testKeys    = 2000
		specTimeout = 3 * time.Minute
	)

	node := func(ctx context.Context, s *redisServer) *redis.Node {
		GinkgoHelper()
		n := redis.NewNode(s.name, s.addr(), "")
		Expect(n.Init(ctx, 5, 200*time.Millisecond)).To(Succeed())
		DeferCleanup(n.Close)
		return n
	}
	ownerIDs := func(owners []redis.ClusterNode) []string {
		ids := make([]string, 0, len(owners))
		for _, o := range owners {
			ids = append(ids, o.ID)
		}
		return ids
	}

	It("reports the slots of a removed primary that shuts down in the middle of its drain, while cluster_state is ok",
		func(ctx SpecContext) {
			requireRedisBinaries()
			a, b, c, d := startRedisServer("node-0"), startRedisServer("node-1"), startRedisServer("node-2"),
				startRedisServer("node-3")
			formRedisCluster(ctx, a, b, c, d)
			writeRedisKeys(ctx, a, testKeys)
			removedID := d.id(ctx)
			kept := []*redis.Node{node(ctx, a), node(ctx, b), node(ctx, c)}

			owners, err := reconciler.UnservedSlotOwners(ctx, kept)
			Expect(err).NotTo(HaveOccurred())
			Expect(ownerIDs(owners)).To(Equal([]string{removedID}), "the primary to drain owns slots")

			// Half of the drain is done when the pod is deleted: Redis shuts down as on a pod deletion, its data on the
			// volume, and the StatefulSet would recreate it.
			n, err := d.client().CountSlotsForNode(ctx, removedID)
			Expect(err).NotTo(HaveOccurred())
			_, err = d.client().ClusterReshard(ctx, removedID, a.id(ctx), n/2)
			Expect(err).NotTo(HaveOccurred())
			d.stop()

			info, err := a.client().GetClusterInfo(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(info.State).To(Equal("ok"), "the peers have not flagged the node yet: cluster_state does not tell")
			Expect(info.SlotsOK).To(Equal(redisClusterSlots))

			owners, err = reconciler.UnservedSlotOwners(ctx, kept)
			Expect(err).NotTo(HaveOccurred())
			Expect(ownerIDs(owners)).To(Equal([]string{removedID}))

			// Once the peers flag it, it is still reported.
			eventuallyRedis(func(g Gomega) {
				owners, err := reconciler.UnservedSlotOwners(ctx, kept)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(owners).To(HaveLen(1))
				g.Expect(owners[0].ID).To(Equal(removedID))
				g.Expect(strings.Split(owners[0].Flags, ",")).To(ContainElement("fail"))
			})

			// The pod comes back on its volume, with its ID and its slots, the drain completes and the node is removed:
			// every slot is on a kept primary and no key is lost.
			d.start()
			waitRedisConverged(ctx, a, b, c, d)
			reshardAllRedis(ctx, d, a)
			forgetRedisNode(ctx, removedID, a, b, c)
			d.stop()
			eventuallyRedis(func(g Gomega) {
				owners, err := reconciler.UnservedSlotOwners(ctx, kept)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(owners).To(BeEmpty())
			})
			expectRedisKeysReadable(ctx, a, testKeys)
		}, NodeTimeout(specTimeout))
})
