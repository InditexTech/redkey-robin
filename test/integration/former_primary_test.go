// SPDX-FileCopyrightText: 2027 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// A primary that was cut off kept claiming its slots after its replica had taken them over, and a scale-down that read
// the owners from the nodes drained the new primary (redkey-robin#267).
var _ = Describe("A primary that does not know that its shard was taken over (real Redis)", Label("redis"), func() {
	It("is told from the new one until it rejoins the cluster", func(ctx SpecContext) {
		requireRedisBinaries()
		a, b, c := startUpgradeServer("a", false), startUpgradeServer("b", false), startUpgradeServer("c", false)
		r := startUpgradeServer("r", false)
		all := []*redisServer{a, b, c, r}
		formRedisCluster(ctx, a, b, c)
		meetRedis(ctx, a, r)
		waitRedisConverged(ctx, all...)
		Expect(r.client().ClusterReplicate(ctx, a.id(ctx))).To(Succeed())
		eventuallyRedis(func(g Gomega) { g.Expect(replicatesX(ctx, r, a)).To(BeTrue()) })
		former := func() string {
			GinkgoHelper()
			nodes := make([]*redis.Node, 0, len(all))
			for _, s := range all {
				n := redis.NewNode(s.name, s.addr(), "")
				defer func() { _ = n.Close() }()
				Expect(n.Init(ctx, 5, 200*time.Millisecond)).To(Succeed())
				Expect(n.RefreshInfo(ctx)).To(Succeed())
				nodes = append(nodes, n)
			}
			if f := reconciler.FormerPrimaryForTest(nodes); f != nil {
				return f.Name
			}
			return ""
		}
		Expect(former()).To(BeEmpty())

		By("bringing the primary back where no other node can reach it, after its replica has taken over")
		a.stop()
		eventuallyRedis(func(g Gomega) {
			st, err := r.client().GetSelfState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(st.Master && st.Slots > 0).To(BeTrue())
		})
		conf := filepath.Join(a.dir, "nodes.conf")
		raw, err := os.ReadFile(conf)
		Expect(err).NotTo(HaveOccurred())
		var own []string
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.Contains(line, "myself") || strings.HasPrefix(line, "vars") {
				own = append(own, line)
			}
		}
		Expect(own).To(HaveLen(2))
		Expect(os.WriteFile(conf, []byte(strings.Join(own, "\n")+"\n"), 0o600)).To(Succeed())
		moveTo(a, freeRedisPort())
		eventuallyRedis(func(g Gomega) {
			st, err := a.client().GetSelfState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(st.Master && st.Slots > 0).To(BeTrue(), "the former primary claims no slots")
		})
		Expect(former()).To(Equal("a"))

		By("letting it reach the cluster again")
		meetRedis(ctx, b, a)
		eventuallyRedis(func(g Gomega) {
			isReplica, err := a.client().IsReplica(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(isReplica).To(BeTrue())
		})
		Expect(former()).To(BeEmpty())
	}, SpecTimeout(2*time.Minute))
})
