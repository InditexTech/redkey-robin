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
	goredis "github.com/redis/go-redis/v9"

	"github.com/inditextech/redkey-robin/internal/redis"
)

// A replica that a message of its former primary names as that primary's new primary becomes a primary for the cluster
// without stopping its replication (redkey-robin#256). It happened when a terminating primary handed its shard over to
// a replica while Robin promoted another one.

const splitRoleKeys = 300

// selfFlags returns the flags of a node's own CLUSTER NODES entry.
func selfFlags(ctx context.Context, s *redisServer) string {
	GinkgoHelper()
	for _, n := range viewOf(ctx, s) {
		if strings.Contains(n.Flags, "myself") {
			return n.Flags
		}
	}
	Fail(s.name + " does not list itself")
	return ""
}

func dbSize(ctx context.Context, s *redisServer) int64 {
	GinkgoHelper()
	c := goredis.NewClient(&goredis.Options{Addr: s.addr()})
	defer func() { _ = c.Close() }()
	n, err := c.DBSize(ctx).Result()
	Expect(err).NotTo(HaveOccurred())
	return n
}

// dropPackets makes a node drop the cluster bus packets of a type (1 is PONG), or none when the type is -1.
func dropPackets(ctx context.Context, s *redisServer, packetType int) {
	GinkgoHelper()
	c := goredis.NewClient(&goredis.Options{Addr: s.addr()})
	defer func() { _ = c.Close() }()
	Expect(c.Do(ctx, "DEBUG", "DROP-CLUSTER-PACKET-FILTER", packetType).Err()).To(Succeed())
}

// followsNode reports whether the node is a replica of master in its own view.
func followsNode(ctx context.Context, c *redis.Client, masterID string) bool {
	nodes, err := c.GetClusterNodes(ctx)
	if err != nil {
		return false
	}
	for _, n := range nodes {
		if strings.Contains(n.Flags, "myself") {
			return strings.Contains(n.Flags, "slave") && n.Primary == masterID
		}
	}
	return false
}

func replicatesX(ctx context.Context, s, x *redisServer) bool {
	GinkgoHelper()
	link, err := s.client().GetReplicaLink(ctx)
	Expect(err).NotTo(HaveOccurred())
	return link.Replica && link.MasterID == x.id(ctx) && link.LinkUp
}

var _ = Describe("A node that is a primary for the cluster and still replicates", func() {
	It("is emptied and met again by membership healing, and copies its primary in full", func(ctx SpecContext) {
		requireRedisBinaries()
		debug := "enable-debug-command yes"
		a := startUpgradeServer("a", true, debug)
		b := startUpgradeServer("b", true, debug)
		c := startUpgradeServer("c", true, debug)
		x := startUpgradeServer("x", true, debug)
		y := startUpgradeServer("y", true, debug)
		formRedisCluster(ctx, a, b, c)
		meetRedis(ctx, a, x)
		meetRedis(ctx, a, y)
		waitRedisConverged(ctx, a, b, c, x, y)
		Expect(x.client().ClusterReplicate(ctx, a.id(ctx))).To(Succeed())
		Expect(y.client().ClusterReplicate(ctx, a.id(ctx))).To(Succeed())
		eventuallyRedis(func(g Gomega) {
			g.Expect(replicatesX(ctx, x, a) && replicatesX(ctx, y, a)).To(BeTrue())
		})
		writeRedisKeys(ctx, b, splitRoleKeys)

		// x takes the shard over from a without learning that a follows it, and a is killed before it can tell x. y
		// then takes it over from x, and a, restarted from its nodes.conf, tells x that it follows it.
		dropPackets(ctx, x, 1)
		Expect(x.client().ClusterFailover(ctx)).To(Succeed())
		Eventually(func() bool {
			isReplica, err := a.client().IsReplica(ctx)
			return err == nil && isReplica
		}).WithTimeout(10 * time.Second).WithPolling(time.Millisecond).Should(BeTrue())
		Expect(a.cmd.Process.Kill()).To(Succeed())
		_ = a.cmd.Wait()
		a.cmd = nil
		// y must be a replica of x before its takeover, or it takes the shard of a.
		yc, xc, xID := y.client(), x.client(), x.id(ctx)
		Eventually(func() bool {
			if followsNode(ctx, yc, xID) {
				return true
			}
			_ = yc.ClusterReplicate(ctx, xID)
			return false
		}).WithTimeout(10 * time.Second).WithPolling(10 * time.Millisecond).Should(BeTrue())
		dropPackets(ctx, x, -1)
		// y may hold the epoch of x, and then its takeover keeps it. A newer epoch in the cluster makes it take a higher one.
		cc := goredis.NewClient(&goredis.Options{Addr: c.addr()})
		DeferCleanup(cc.Close)
		bumped, err := cc.Do(ctx, "CLUSTER", "BUMPEPOCH").Text()
		Expect(err).NotTo(HaveOccurred())
		_, epoch, _ := strings.Cut(bumped, " ")
		eventuallyRedis(func(g Gomega) {
			info, err := yc.GetClusterInfo(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(info.Raw()["cluster_current_epoch"]).To(Equal(epoch))
		})
		Expect(yc.ClusterFailoverTakeover(ctx)).To(Succeed())
		yID := y.id(ctx)
		Eventually(func() bool { return followsNode(ctx, xc, yID) }).
			WithTimeout(10 * time.Second).WithPolling(time.Millisecond).Should(BeTrue())
		a.start()

		eventuallyRedis(func(g Gomega) {
			isReplica, err := x.client().IsReplica(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(selfFlags(ctx, x)).To(Equal("myself,master"))
			g.Expect(isReplica).To(BeTrue())
		})
		Expect(dbSize(ctx, x)).To(Equal(dbSize(ctx, y)))

		all := []*redisServer{a, b, c, x, y}
		waitRedisConverged(ctx, all...)
		Expect(healEphemeral(ctx, b, a, c, x, y)).To(BeTrue())

		st, err := x.client().GetNodeState(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(st.Pristine()).To(BeTrue(), "x is not an empty node on its own: %+v", st)
		Expect(st.ID).To(Equal(xID))
		isReplica, err := x.client().IsReplica(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(isReplica).To(BeFalse(), "x still replicates")

		// The heal meets it again by IP, and every server here has the same one.
		meetRedis(ctx, b, x)
		waitRedisConverged(ctx, all...)
		Expect(x.client().ClusterReplicate(ctx, y.id(ctx))).To(Succeed())
		eventuallyRedis(func(g Gomega) {
			g.Expect(replicatesX(ctx, x, y)).To(BeTrue())
			g.Expect(dbSize(ctx, x)).To(Equal(dbSize(ctx, y)))
		})
		Expect(dbSize(ctx, x)).To(BeNumerically(">", 0))
		expectRedisKeysReadable(ctx, b, splitRoleKeys)
	})
})
