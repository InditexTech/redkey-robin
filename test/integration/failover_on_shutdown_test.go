// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	goredis "github.com/redis/go-redis/v9"

	"github.com/inditextech/redkey-robin/internal/kubernetes"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// ensureTimeoutCommand puts a timeout command in the PATH where there is none, as on macOS: the Redis images have it,
// and the hook bounds its calls with it.
func ensureTimeoutCommand() {
	GinkgoHelper()
	if _, err := exec.LookPath("timeout"); err == nil {
		return
	}
	dir := GinkgoT().TempDir()
	Expect(os.WriteFile(filepath.Join(dir, "timeout"), []byte(`#!/bin/sh
seconds=$1; shift
"$@" & command=$!
( sleep "$seconds"; kill "$command" ) >/dev/null 2>&1 & watchdog=$!
wait "$command"; status=$?
kill "$watchdog" 2>/dev/null
exit $status
`), 0o700)).To(Succeed())
	GinkgoT().Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

var _ = Describe("The preStop hook of a primary (real Redis)", Label("redis"), func() {
	const keys = 1000

	// runHook runs the hook of the node as the kubelet would, with the redis.conf that it reads the password from.
	runHook := func(ctx context.Context, s *redisServer, conf ...string) (string, time.Duration) {
		GinkgoHelper()
		path := filepath.Join(GinkgoT().TempDir(), "redis.conf")
		if len(conf) == 0 {
			conf = []string{""}
		}
		Expect(os.WriteFile(path, []byte(conf[0]), 0o600)).To(Succeed())
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		start := time.Now()
		out, err := exec.CommandContext(ctx, "sh", "-c", kubernetes.FailoverOnShutdownScript(s.port, path)).
			CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), "the hook must exit 0: %s", out)
		return string(out), time.Since(start)
	}

	// shard starts three primaries, and a replica of the second one with keys copied.
	shard := func(ctx context.Context, extra ...string) (a, b, replica *redisServer) {
		GinkgoHelper()
		requireRedisBinaries()
		var c *redisServer
		a, c = startUpgradeServer("a", true), startUpgradeServer("c", true)
		b = startUpgradeServer("b", true, "enable-debug-command yes")
		replica = startUpgradeServer("replica", true, extra...)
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
		return a, b, replica
	}

	isReplica := func(ctx context.Context, s *redisServer) bool {
		GinkgoHelper()
		st, err := s.client().GetSelfState(ctx)
		Expect(err).NotTo(HaveOccurred())
		return !st.Master
	}

	It("hands the shard over to its replica, also one with nofailover, without losing a key", func(ctx SpecContext) {
		a, b, replica := shard(ctx, "cluster-replica-no-failover yes")

		out, _ := runHook(ctx, b)

		Expect(out).To(ContainSubstring("took the shard over"))
		Expect(isReplica(ctx, replica)).To(BeFalse())
		Expect(isReplica(ctx, b)).To(BeTrue())
		expectRedisKeysReadable(ctx, a, keys)
	})

	It("does nothing on a replica and on a primary without slots", func(ctx SpecContext) {
		a, b, replica := shard(ctx)
		empty := startUpgradeServer("empty", true)
		meetRedis(ctx, a, empty)
		waitRedisConverged(ctx, a, b, replica, empty)

		for _, s := range []*redisServer{replica, empty} {
			out, took := runHook(ctx, s)
			Expect(out).To(BeEmpty(), s.name)
			Expect(took).To(BeNumerically("<", 3*time.Second), s.name)
		}
		Expect(isReplica(ctx, replica)).To(BeTrue())
		Expect(isReplica(ctx, b)).To(BeFalse())
	})

	It("reads the password from redis.conf, and gives up at once with a stale one", func(ctx SpecContext) {
		_, b, replica := shard(ctx)
		for _, s := range []*redisServer{replica, b} {
			client := goredis.NewClient(&goredis.Options{Addr: s.addr()})
			DeferCleanup(client.Close)
			Expect(client.ConfigSet(ctx, "masterauth", "new-secret").Err()).To(Succeed())
			Expect(client.ConfigSet(ctx, "requirepass", "new-secret").Err()).To(Succeed())
		}
		authed := func(s *redisServer) *redis.Client {
			c := redis.NewClient(s.addr(), "new-secret")
			DeferCleanup(c.Close)
			return c
		}

		_, took := runHook(ctx, b, "requirepass old-secret\n")
		Expect(took).To(BeNumerically("<", 3*time.Second))
		st, err := authed(b).GetSelfState(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(st.Master).To(BeTrue())

		out, _ := runHook(ctx, b, "requirepass new-secret\n")
		Expect(out).To(ContainSubstring("took the shard over"))
		st, err = authed(replica).GetSelfState(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(st.Master).To(BeTrue())
	})

	It("does not wait for a replica that does not answer", func(ctx SpecContext) {
		ensureTimeoutCommand()
		_, b, replica := shard(ctx)
		Expect(replica.cmd.Process.Signal(syscall.SIGSTOP)).To(Succeed())
		DeferCleanup(func() { _ = replica.cmd.Process.Signal(syscall.SIGCONT) })

		_, took := runHook(ctx, b)

		// A replica that hangs is still listed online for a while: the command to it is bounded.
		Expect(took).To(BeNumerically("<", 15*time.Second))
		Expect(isReplica(ctx, b)).To(BeFalse())
	})

	// migrateFrom starts the migration of the first slots of b to a.
	migrateFrom := func(ctx context.Context, a, b *redisServer) {
		GinkgoHelper()
		self, ok := knows(viewOf(ctx, b), b.id(ctx))
		Expect(ok).To(BeTrue())
		first := redis.OwnedSlotRanges(self.Slots)[0].Start
		client := goredis.NewClient(&goredis.Options{Addr: a.addr()})
		DeferCleanup(client.Close)
		Expect(client.Do(ctx, "CLUSTER", "MIGRATION", "IMPORT", first, first+999).Err()).To(Succeed())
	}

	It("waits until the node knows that the slots it migrated are gone", func(ctx SpecContext) {
		a, b, replica := shard(ctx)

		// b has sent everything and does not hear yet that a took the slots, which is when a failover crashes it.
		dropPackets(ctx, b, 1)
		migrateFrom(ctx, a, b)
		eventuallyRedis(func(g Gomega) { g.Expect(a.log()).To(ContainSubstring("completed for slots")) })
		go func() {
			defer GinkgoRecover()
			time.Sleep(time.Second)
			dropPackets(ctx, b, -1)
		}()
		out, _ := runHook(ctx, b)

		Expect(out).To(ContainSubstring("took the shard over"), b.log())
		Expect(b.log()).NotTo(ContainSubstring("Cancelled due to manual failover"))
		Expect(isReplica(ctx, replica)).To(BeFalse())
		Expect(isReplica(ctx, b)).To(BeTrue())
		expectRedisKeysReadable(ctx, a, keys)
	})

	It("hands the shard over all the same when a migration takes long", func(ctx SpecContext) {
		a, b, replica := shard(ctx)
		client := goredis.NewClient(&goredis.Options{Addr: b.addr()})
		DeferCleanup(client.Close)
		Expect(client.ConfigSet(ctx, "rdb-key-save-delay", "1000000").Err()).To(Succeed())
		migrateFrom(ctx, a, b)
		eventuallyRedis(func(g Gomega) { g.Expect(b.log()).To(ContainSubstring("Migrate task")) })

		out, took := runHook(ctx, b)

		Expect(out).To(ContainSubstring("took the shard over"), b.log())
		Expect(b.log()).To(ContainSubstring("Cancelled due to manual failover"))
		Expect(took).To(BeNumerically("<", 15*time.Second))
		Expect(isReplica(ctx, replica)).To(BeFalse())
		expectRedisKeysReadable(ctx, a, keys)
	})
})
