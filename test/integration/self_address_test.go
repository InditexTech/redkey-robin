// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	goredis "github.com/redis/go-redis/v9"

	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// A node restarted from its nodes.conf under another IP (a pod recreated on its PVC) keeps listing
// its old address for itself, while its peers show the right one. Membership healing runs from a
// seed node and compares every entry with the live pod IPs, so it used to take the seed for a ghost:
// it forgot a slotless seed from the cluster and, when the seed owned slots and had a replica, took the
// replica over its shard.

const staleSelfIP = "127.0.0.9"

// restartUnderAnotherIP restarts s on its data directory with its own entry in nodes.conf carrying
// another IP, as a pod does when it comes back with a new address.
func restartUnderAnotherIP(ctx context.Context, s *redisServer) {
	GinkgoHelper()
	s.stop()
	confPath := filepath.Join(s.dir, "nodes.conf")
	conf, err := os.ReadFile(confPath)
	Expect(err).NotTo(HaveOccurred())
	lines := strings.Split(string(conf), "\n")
	for i, line := range lines {
		if strings.Contains(line, "myself") {
			lines[i] = strings.Replace(line, fmt.Sprintf("127.0.0.1:%d", s.port), fmt.Sprintf("%s:%d", staleSelfIP, s.port), 1)
		}
	}
	Expect(os.WriteFile(confPath, []byte(strings.Join(lines, "\n")), 0o600)).To(Succeed())
	s.start()

	raw := goredis.NewClient(&goredis.Options{Addr: s.addr()})
	DeferCleanup(raw.Close)
	listing, err := raw.ClusterNodes(ctx).Result()
	Expect(err).NotTo(HaveOccurred())
	Expect(listing).To(ContainSubstring(fmt.Sprintf("%s:%d", staleSelfIP, s.port)),
		"Redis lists the stale address for the node itself")
}

// healFrom runs membership healing with seed first among the live pods, as the pod list is ordered.
func healFrom(ctx context.Context, seed *redisServer, others ...*redisServer) bool {
	GinkgoHelper()
	hr := reconciler.NewHealthReconciler(nil, func(addr, password string) *redis.Client {
		return redis.NewClient(addr, password)
	}, config.NewRuntimeConfig(), nil)
	live := make([]health.Node, 0, 1+len(others))
	live = append(live, health.Node{Name: seed.name, Addr: seed.addr()})
	for _, o := range others {
		live = append(live, health.Node{Name: o.name, Addr: o.addr()})
	}
	changed, err := hr.HealMembership(ctx, live, "", false, false)
	Expect(err).NotTo(HaveOccurred())
	return changed
}

var _ = Describe("The address a node lists for itself", func() {
	It("is the one it is reached at", func() {
		requireRedisBinaries()
		ctx := context.Background()
		a := startUpgradeServer("a", false)
		b := startUpgradeServer("b", false)
		formRedisCluster(ctx, a, b)
		restartUnderAnotherIP(ctx, a)

		nodes, err := a.client().GetClusterNodes(ctx)
		Expect(err).NotTo(HaveOccurred())
		var self []redis.ClusterNode
		for _, n := range nodes {
			if strings.Contains(n.Flags, "myself") {
				self = append(self, n)
			}
		}
		Expect(self).To(HaveLen(1))
		Expect(self[0].IP).To(Equal("127.0.0.1"))
		Expect(self[0].Addr).To(HavePrefix(fmt.Sprintf("127.0.0.1:%d@", a.port)))
	})

	It("does not get a slotless seed forgotten by membership healing", func() {
		requireRedisBinaries()
		ctx := context.Background()
		a := startUpgradeServer("a", false)
		b := startUpgradeServer("b", false)
		c := startUpgradeServer("c", false)
		empty := startUpgradeServer("empty", false)
		formRedisCluster(ctx, a, b, c)
		meetRedis(ctx, a, empty)
		waitRedisConverged(ctx, a, b, c, empty)
		emptyID := empty.id(ctx)
		restartUnderAnotherIP(ctx, empty)

		Expect(healFrom(ctx, empty, a, b, c)).To(BeFalse(), "the seed was taken for a ghost")
		waitRedisConverged(ctx, a, b, c, empty)
		Expect(a.client().GetClusterNodes(ctx)).To(ContainElement(HaveField("ID", emptyID)))
	})
})
