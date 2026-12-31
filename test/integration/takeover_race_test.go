// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// Robin reads the cluster and then asks a dead primary whether it still answers, which takes seconds. Redis elects a
// replica meanwhile: Robin gave the shard up for lost, or promoted another replica over the new primary
// (redkey-robin#260). Here the replica takes the shard over at the moment in which Robin asks the dead primary.
var _ = Describe("A replica that takes the shard of a dead primary over while Robin looks at it", func() {
	const keys = 300

	heal := func(ctx context.Context, hr *reconciler.HealthReconciler, live []health.Node) {
		GinkgoHelper()
		_, err := hr.HealMembership(ctx, live, "", false, true)
		Expect(err).NotTo(HaveOccurred())
	}
	promote := func(ctx context.Context, hr *reconciler.HealthReconciler, live []health.Node) {
		GinkgoHelper()
		promoted, err := hr.PromoteReplicasOfDeadPrimaries(ctx, live, "")
		Expect(err).NotTo(HaveOccurred())
		Expect(promoted).To(BeFalse())
	}

	DescribeTable("keeps the shard, and stays its only primary",
		func(ctx SpecContext, replicas int, run func(context.Context, *reconciler.HealthReconciler, []health.Node)) {
			requireRedisBinaries()
			dead, b, c := startUpgradeServer("dead", true), startUpgradeServer("b", true), startUpgradeServer("c", true)
			formRedisCluster(ctx, dead, b, c)
			all := append(make([]*redisServer, 0, 2+replicas), b, c)
			followers := make([]*redisServer, 0, replicas)
			for i := range replicas {
				r := startUpgradeServer("replica"+string(rune('1'+i)), true, "cluster-replica-no-failover yes")
				meetRedis(ctx, dead, r)
				followers, all = append(followers, r), append(all, r)
			}
			waitRedisConverged(ctx, append([]*redisServer{dead}, all...)...)
			deadID := dead.id(ctx)
			for _, r := range followers {
				Expect(r.client().ClusterReplicate(ctx, deadID)).To(Succeed())
			}
			eventuallyRedis(func(g Gomega) {
				for _, r := range followers {
					g.Expect(replicatesX(ctx, r, dead)).To(BeTrue())
				}
			})
			writeRedisKeys(ctx, b, keys)
			eventuallyRedis(func(g Gomega) {
				for _, r := range followers {
					g.Expect(masterReplOffset(ctx, r)).To(Equal(masterReplOffset(ctx, dead)))
				}
			})
			deadAddr := dead.addr()
			Expect(dead.cmd.Process.Kill()).To(Succeed())
			_ = dead.cmd.Wait()
			dead.cmd = nil
			eventuallyRedis(func(g Gomega) {
				for _, s := range all {
					n, ok := knows(viewOf(ctx, s), deadID)
					g.Expect(ok).To(BeTrue())
					g.Expect(strings.Split(n.Flags, ",")).To(ContainElement("fail"))
				}
			})

			elected := followers[0]
			var once sync.Once
			var log bytes.Buffer
			hr := reconciler.NewHealthReconciler(nil, func(addr, password string) *redis.Client {
				if addr == deadAddr {
					once.Do(func() {
						Expect(elected.client().ClusterFailoverTakeover(ctx)).To(Succeed())
						eventuallyRedis(func(g Gomega) {
							for _, r := range followers[1:] {
								g.Expect(replicatesX(ctx, r, elected)).To(BeTrue())
							}
						})
					})
				}
				return redis.NewClient(addr, password)
			}, config.NewRuntimeConfig(), slog.New(slog.NewTextHandler(io.MultiWriter(&log, GinkgoWriter), nil)))
			live := make([]health.Node, 0, len(all))
			for _, s := range all {
				live = append(live, health.Node{Name: s.name, Addr: s.addr()})
			}

			run(ctx, hr, live)

			Expect(log.String()).To(ContainSubstring("have been taken over already"))
			Expect(log.String()).NotTo(ContainSubstring("Giving up the slots"))
			st, err := elected.client().GetSelfState(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(st.Master && st.Slots > 0).To(BeTrue(), "%s lost the shard", elected.name)
			for _, r := range followers[1:] {
				Expect(replicatesX(ctx, r, elected)).To(BeTrue(), "%s was promoted over %s", r.name, elected.name)
			}
			expectRedisKeysReadable(ctx, b, keys)
		},
		Entry("when it is the only replica", 1, heal),
		Entry("when the shard has another replica", 2, heal),
		Entry("when the shard has another replica and a pod of the cluster is not up", 2, promote),
	)
})
