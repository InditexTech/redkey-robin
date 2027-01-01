// SPDX-FileCopyrightText: 2027 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"log/slog"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
)

const emptySurplusKeys = 1000

// A scale-down to three primaries with faults ended with two slot owners, each with its replica, and two empty
// primaries: no slot owner needed a replica, so none was demoted and the scale never ended (redkey-robin#263).
var _ = Describe("A surplus primary when another one is empty too (real Redis)", Label("redis"), func() {
	It("follows the empty one that stays, and the slots are balanced over the three", func(ctx SpecContext) {
		requireRedisBinaries()
		names := []string{"a", "b", "ra", "rb", "x", "y"}
		servers := make([]*redisServer, 0, len(names))
		for _, name := range names {
			servers = append(servers, startUpgradeServer(name, true))
		}
		a, b, ra, rb := servers[0], servers[1], servers[2], servers[3]
		formRedisCluster(ctx, a, b)
		for _, s := range servers[2:] {
			meetRedis(ctx, a, s)
		}
		waitRedisConverged(ctx, servers...)
		Expect(ra.client().ClusterReplicate(ctx, a.id(ctx))).To(Succeed())
		Expect(rb.client().ClusterReplicate(ctx, b.id(ctx))).To(Succeed())
		eventuallyRedis(func(g Gomega) {
			g.Expect(replicatesX(ctx, ra, a) && replicatesX(ctx, rb, b)).To(BeTrue())
		})
		writeRedisKeys(ctx, a, emptySurplusKeys)
		nodes := make([]health.Node, 0, len(servers))
		for _, s := range servers {
			nodes = append(nodes, health.Node{Name: s.name, Addr: s.addr()})
		}
		hr := reconciler.NewHealthReconciler(linkChecker(), func(addr, password string) *redis.Client {
			return redis.NewClient(addr, password)
		}, config.NewRuntimeConfig(), slog.New(slog.NewTextHandler(GinkgoWriter, nil)))

		By("correcting the topology, as the scale does before it ends")
		Eventually(func() (bool, error) {
			ok, _, err := hr.RemediateReplicaTopology(ctx, nodes, "", 3, 1)
			return ok, err
		}).WithTimeout(30 * time.Second).WithPolling(time.Second).Should(BeTrue())
		Expect(replicatesX(ctx, ra, a) && replicatesX(ctx, rb, b)).To(BeTrue(), "a slot owner lost its replica")

		By("balancing the slots, as the health checks do afterwards")
		Eventually(func(g Gomega) {
			_, err := hr.Reconcile(ctx, nodes, "", 3, 1)
			g.Expect(err).NotTo(HaveOccurred())
			var slots []int
			for _, n := range viewOf(ctx, a) {
				if strings.Contains(n.Flags, "master") {
					ranges, err := redis.ParseSlotRanges(n.Slots)
					g.Expect(err).NotTo(HaveOccurred())
					slots = append(slots, redis.CountSlots(ranges))
				}
			}
			g.Expect(slots).To(HaveLen(3))
			g.Expect(slots).To(HaveEach(BeNumerically("~", redisClusterSlots/3, 200)))
		}).WithTimeout(2 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
		expectRedisKeysReadable(ctx, a, emptySurplusKeys)
	}, SpecTimeout(5*time.Minute))
})
