// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"strings"
	"syscall"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/inditextech/redkey-robin/internal/redis"
)

// The replica of a dead primary that does not answer for a while may hold the only copy of the shard. Membership
// healing of an ephemeral cluster took it for a replica that held nothing: it forgot both, covered the slots again
// empty and, when the replica was back, its copy was of no use (redkey-robin#237).
var _ = Describe("A dead primary whose replica does not answer (real Redis, ephemeral)", Label("redis"), func() {
	const keys = 1000

	It("is kept until the replica answers, which then takes the shard over with every key", func(ctx SpecContext) {
		requireRedisBinaries()
		a, b, c := startUpgradeServer("a", true), startUpgradeServer("b", true), startUpgradeServer("c", true)
		// Redis must not elect the replica when it is back: what is tested is what Robin does.
		replica := startUpgradeServer("replica", true, "cluster-replica-no-failover yes")
		formRedisCluster(ctx, a, b, c)
		meetRedis(ctx, a, replica)
		waitRedisConverged(ctx, a, b, c, replica)
		Expect(replica.client().ClusterReplicate(ctx, b.id(ctx))).To(Succeed())
		writeRedisKeys(ctx, a, keys)
		eventuallyRedis(func(g Gomega) {
			g.Expect(masterReplOffset(ctx, replica)).To(Equal(masterReplOffset(ctx, b)))
			link, err := replica.client().GetReplicaLink(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(link.LinkUp && !link.Syncing).To(BeTrue())
		})
		primaryID, replicaID := b.id(ctx), replica.id(ctx)

		By("stopping the process of the replica and killing the primary")
		Expect(replica.cmd.Process.Signal(syscall.SIGSTOP)).To(Succeed())
		DeferCleanup(func() { _ = replica.cmd.Process.Signal(syscall.SIGCONT) })
		Expect(b.cmd.Process.Kill()).To(Succeed())
		_ = b.cmd.Wait()
		b.cmd = nil
		eventuallyRedis(func(g Gomega) {
			for _, id := range []string{primaryID, replicaID} {
				n, ok := knows(viewOf(ctx, a), id)
				g.Expect(ok).To(BeTrue())
				g.Expect(strings.Split(n.Flags, ",")).To(ContainElement("fail"), "%s is not flagged as failed yet", id)
			}
		})

		By("healing while the replica does not answer")
		for range 3 {
			healEphemeral(ctx, a, c, replica)
			for _, s := range []*redisServer{a, c} {
				n, ok := knows(viewOf(ctx, s), primaryID)
				Expect(ok).To(BeTrue(), "%s forgot the primary", s.name)
				Expect(redis.OwnsSlots(n.Slots)).To(BeTrue(), "the slots of the primary were given away")
				_, ok = knows(viewOf(ctx, s), replicaID)
				Expect(ok).To(BeTrue(), "%s forgot the replica", s.name)
			}
		}

		By("healing once it answers again")
		Expect(replica.cmd.Process.Signal(syscall.SIGCONT)).To(Succeed())
		eventuallyRedis(func(g Gomega) {
			healEphemeral(ctx, a, c, replica)
			g.Expect(replica.state(ctx).IsReplica).To(BeFalse(), "the replica did not take the shard over")
		})
		expectRedisKeysReadable(ctx, a, keys)
	})
})
