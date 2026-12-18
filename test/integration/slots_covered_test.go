// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// A cluster whose slots were owned by a deleted node reported SlotsCovered=True for three hours: Redis keeps the slots
// of a node that is gone assigned to it (redkey-robin#145). This spec runs Robin's health check against real Redis
// with a primary that stops.
var _ = Describe("Slot coverage with a primary that is gone (integration, real Redis)", Label("redis"), func() {
	It("reports the slots of a stopped primary as not covered, while cluster_state is ok", func(ctx SpecContext) {
		requireRedisBinaries()
		a, b, c, d := startRedisServer("node-0"), startRedisServer("node-1"), startRedisServer("node-2"),
			startRedisServer("node-3")
		formRedisCluster(ctx, a, b, c, d)
		goneID := d.id(ctx)
		checker := health.NewChecker(nil, func(addr, password string) health.ClusterClient {
			return redis.NewClient(addr, password)
		}, 5*time.Second)
		DeferCleanup(checker.CloseAll)
		check := func(servers ...*redisServer) *health.Report {
			nodes := make([]health.Node, 0, len(servers))
			for _, s := range servers {
				nodes = append(nodes, health.Node{Name: s.name, Addr: s.addr()})
			}
			report, _ := checker.Check(ctx, nodes, "", 4, 0)
			return report
		}

		report := check(a, b, c, d)
		Expect(report.SlotsCoveredOK).To(BeTrue(), "%+v", report)

		d.stop()
		// The servers of this suite run with cluster-require-full-coverage no, like a cluster that keeps serving the
		// slots it can: cluster_state stays ok once the node is flagged, so it never tells.
		eventuallyRedis(func(g Gomega) {
			report := check(a, b, c)
			g.Expect(report).NotTo(BeNil())
			g.Expect(report.SlotsCoveredOK).To(BeFalse())
			g.Expect(report.UncoveredSlots).To(BeEmpty(), "the slots are still assigned to the node that is gone")
			g.Expect(report.UnservedOwners).To(HaveLen(1))
			g.Expect(report.UnservedOwners[0].ID).To(Equal(goneID))
			g.Expect(report.UnservedOwners[0].Slots).To(Equal([]redis.SlotRange{{Start: 12288, End: 16383}}))
			g.Expect(report.ClusterInfo.State).To(Equal("ok"))
		})
	}, NodeTimeout(2*time.Minute))
})
