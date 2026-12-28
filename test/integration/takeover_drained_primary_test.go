// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	goredis "github.com/redis/go-redis/v9"

	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// A scale-down drains a primary and points its replica, which stays, at a kept primary that has no synced replica on a
// kept pod. Until the synchronization has loaded, that replica holds the data of the drained primary, which owns no
// slots by then but is still a primary, with an offset from that stream that is higher than the one of the real
// replica. When the kept primary dies, the takeover of Robin promoted it, and the real replica flushed its copy of the
// (redkey-robin#235: a soak with replicas on Kind lost a whole shard in its first round).
var _ = Describe("Takeover of a dead primary when a replica holds the data of a drained primary (real Redis)",
	Label("redis"), func() {
		const keys = 1000

		It("promotes the real replica, not the one pointed at the primary from a drained one", func(ctx SpecContext) {
			requireRedisBinaries()
			a, b, c, d := startUpgradeServer("a", true), startUpgradeServer("b", true),
				startUpgradeServer("c", true), startUpgradeServer("d", true)
			// Both replicas keep from taking a shard over by themselves, so that it is the takeover that decides.
			realReplica := startUpgradeServer("real", true, "cluster-replica-no-failover yes")
			pointed := startUpgradeServer("pointed", true, "cluster-replica-no-failover yes")
			formRedisCluster(ctx, a, b, c, d)
			meetRedis(ctx, a, realReplica)
			meetRedis(ctx, a, pointed)
			waitRedisConverged(ctx, a, b, c, d, realReplica, pointed)
			Expect(realReplica.client().ClusterReplicate(ctx, b.id(ctx))).To(Succeed())
			Expect(pointed.client().ClusterReplicate(ctx, d.id(ctx))).To(Succeed())
			writeRedisKeys(ctx, a, keys)

			By("giving d a longer replication stream than the one of b, copied by pointed")
			raw := goredis.NewClient(&goredis.Options{Addr: d.addr()})
			DeferCleanup(func() { _ = raw.Close() })
			for i, written := 0, 0; written < 500 && i < 20000; i++ {
				if raw.Set(ctx, fmt.Sprintf("own-key-%d", i), i, 0).Err() == nil { // a MOVED error is a slot of another primary
					written++
				}
			}
			eventuallyRedis(func(g Gomega) {
				for _, r := range []*redisServer{realReplica, pointed} {
					state, err := r.client().ReplicaState(ctx)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(state.Synced).To(BeTrue(), "%s has not synced", r.name)
				}
				g.Expect(masterReplOffset(ctx, d)).To(BeNumerically(">", masterReplOffset(ctx, b)))
			})

			By("draining d onto a and c, so that it stays a primary that owns no slots")
			total, err := d.client().CountSlotsForNode(ctx, d.id(ctx))
			Expect(err).NotTo(HaveOccurred())
			for _, move := range []struct {
				to *redisServer
				n  int
			}{{a, total / 2}, {c, total - total/2}} {
				eventuallyRedis(func(g Gomega) {
					res, err := d.client().ClusterCheck(ctx)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(res.Errors).To(BeEmpty())
				})
				_, err := d.client().ClusterReshard(ctx, d.id(ctx), move.to.id(ctx), move.n)
				Expect(err).NotTo(HaveOccurred(), "draining d onto %s", move.to.name)
			}
			eventuallyRedis(func(g Gomega) {
				st := d.state(ctx)
				g.Expect(st.OwnsSlots).To(BeFalse(), "d still owns slots")
				g.Expect(st.IsReplica).To(BeFalse(), "Redis turned the drained primary into a replica")
			})
			dIDs, err := d.client().ReplicationIDs(ctx)
			Expect(err).NotTo(HaveOccurred())
			bIDs, err := b.client().ReplicationIDs(ctx)
			Expect(err).NotTo(HaveOccurred())

			By("stopping the primary b and pointing, as the scale-down does, the replica of d at it")
			primaryID := b.id(ctx)
			b.stop()
			Expect(pointed.client().ClusterReplicate(ctx, primaryID)).To(Succeed())
			eventuallyRedis(func(g Gomega) {
				expectFailedWithFollowers(ctx, g, a, primaryID, 2)

				own, err := realReplica.client().ReplicaState(ctx)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(own.Synced).To(BeTrue(), "the real replica holds a complete copy")
				g.Expect(own.ReplIDs).To(ContainElement(bIDs[0]))
				other, err := pointed.client().ReplicaState(ctx)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(other.Synced).To(BeTrue(), "it looks synchronized: it was connected, to another primary")
				g.Expect(other.ReplIDs).To(ContainElement(dIDs[0]), "pointed still holds the data of d")
				g.Expect(other.Offset).To(BeNumerically(">", own.Offset), "and its offset is higher")
			})

			By("running the promotion of the replicas of the primaries that are dead")
			hr := reconciler.NewHealthReconciler(nil, func(addr, password string) *redis.Client {
				return redis.NewClient(addr, password)
			}, config.NewRuntimeConfig(), slog.New(slog.NewTextHandler(GinkgoWriter, nil)))
			nodes := []health.Node{
				{Name: "a", Addr: a.addr()}, {Name: "c", Addr: c.addr()}, {Name: "d", Addr: d.addr()},
				{Name: "real", Addr: realReplica.addr()}, {Name: "pointed", Addr: pointed.addr()},
			}
			promoted, err := hr.PromoteReplicasOfDeadPrimaries(ctx, nodes, "")
			Expect(err).NotTo(HaveOccurred())
			Expect(promoted).To(BeTrue(), "the real replica of b must be promoted")

			eventuallyRedis(func(g Gomega) {
				g.Expect(realReplica.state(ctx).IsReplica).To(BeFalse(),
					"the replica that holds the copy of b must be the new primary")
			})
			Expect(pointed.state(ctx).IsReplica).To(BeTrue(),
				"the replica that holds the data of d must not take the shard of b")
			expectRedisKeysReadable(ctx, a, keys)
		})
	})

// expectFailedWithFollowers requires that the view of seed flags the primary as failed and lists the given number of
// replicas as its replicas.
func expectFailedWithFollowers(ctx context.Context, g Gomega, seed *redisServer, primaryID string, followers int) {
	GinkgoHelper()
	cns, err := seed.client().GetClusterNodes(ctx)
	g.Expect(err).NotTo(HaveOccurred())
	failed, listed := false, 0
	for _, cn := range cns {
		failed = failed || (cn.ID == primaryID && slices.Contains(strings.Split(cn.Flags, ","), "fail"))
		if cn.Primary == primaryID {
			listed++
		}
	}
	g.Expect(failed).To(BeTrue(), "the primary is not flagged as failed yet")
	g.Expect(listed).To(Equal(followers), "the cluster must list its replicas as replicas of the primary")
}
