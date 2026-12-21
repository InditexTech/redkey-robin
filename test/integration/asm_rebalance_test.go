// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	goredis "github.com/redis/go-redis/v9"

	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// With Redis >= 8.4 on every node, redis-cli --cluster rebalance moves slots with atomic slot
// migration (CLUSTER MIGRATION IMPORT): the task runs inside Redis and outlives redis-cli. Robin's
// scale-down only retries the rebalance; these specs pin the Redis behavior that makes it safe when
// Robin dies mid-task and when the source of a task dies. A debug fail point keeps the task from
// handing off so it is reliably in progress.

const asmKeys = 3000

// asmCluster forms three primaries (a majority survives the loss of one, so Redis can fail it over)
// and a replica of b.
func asmCluster(ctx context.Context) (a, b, bReplica, c *redisServer) {
	GinkgoHelper()
	requireRedisBinaries()
	a = startUpgradeServer("a", true, "enable-debug-command yes")
	b = startUpgradeServer("b", true, "enable-debug-command yes")
	c = startUpgradeServer("c", true, "enable-debug-command yes")
	bReplica = startUpgradeServer("b-replica", true, "enable-debug-command yes")
	formRedisCluster(ctx, a, b, c)
	meetRedis(ctx, a, bReplica)
	waitRedisConverged(ctx, a, b, c, bReplica)
	Expect(bReplica.client().ClusterReplicate(ctx, b.id(ctx))).To(Succeed())
	eventuallyRedis(func(g Gomega) {
		_, synced, err := bReplica.client().ReplicaSyncedOffset(ctx)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(synced).To(BeTrue())
	})
	writeRedisKeys(ctx, a, asmKeys)
	return a, b, bReplica, c
}

// stallHandoff keeps the migrations whose source is s in progress until cleared.
func stallHandoff(ctx context.Context, s *redisServer, stall bool) {
	GinkgoHelper()
	args := []any{"DEBUG", "ASM-FAILPOINT", "", ""}
	if stall {
		args = []any{"DEBUG", "ASM-FAILPOINT", "migrate-main-channel", "handoff-prep"}
	}
	c := goredis.NewClient(&goredis.Options{Addr: s.addr()})
	defer func() { _ = c.Close() }()
	Expect(c.Do(ctx, args...).Err()).To(Succeed())
}

// drainWithDeadline runs Robin's weighted rebalance draining src into dst and other, cut short
// after d as when Robin restarts.
func drainWithDeadline(ctx context.Context, dst, other, src *redisServer, d time.Duration) error {
	cctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	_, err := dst.client().ClusterRebalanceWithWeights(cctx,
		map[string]int{dst.id(ctx): 1, other.id(ctx): 1, src.id(ctx): 0})
	return err
}

func expectDrained(ctx context.Context, dst, other, src *redisServer) {
	GinkgoHelper()
	eventuallyRedis(func(g Gomega) {
		g.Expect(drainWithDeadline(ctx, dst, other, src, 20*time.Second)).To(Succeed())
		st, err := src.client().GetSelfState(ctx)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(st.Slots).To(BeZero())
	})
	expectRedisKeysReadable(ctx, dst, asmKeys)
}

var _ = Describe("Atomic slot migration during a scale-down rebalance (real Redis)", Label("redis"), func() {
	ctx := context.Background()

	It("completes a migration whose redis-cli was killed, and a retry finishes the drain", func() {
		a, b, _, c := asmCluster(ctx)
		stallHandoff(ctx, b, true)
		Expect(drainWithDeadline(ctx, a, c, b, 5*time.Second)).To(MatchError(ContainSubstring("timed out")))

		// While the task is still in progress a retry does not start another, which Redis would refuse with
		// `overlapping import exists`: it waits for the task (redkey-robin#175).
		err := drainWithDeadline(ctx, a, c, b, 10*time.Second)
		Expect(err).To(MatchError(redis.ErrMigrationsInProgress))
		Expect(err.Error()).To(ContainSubstring(" of slots "))

		stallHandoff(ctx, b, false)
		expectDrained(ctx, a, c, b)

		// The tasks of the rebalance are readable the way the stall watch reads them.
		tasks, err := a.client().ClusterMigrationTasks(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(tasks).NotTo(BeEmpty())
		for _, task := range tasks {
			Expect(task.ID).NotTo(BeEmpty())
			Expect(task.Terminal()).To(BeTrue(), "task %s is %q", task.ID, task.State)
		}
	})

	It("completes a migration whose source died, against the replica promoted in its place", func() {
		a, b, bReplica, c := asmCluster(ctx)
		stallHandoff(ctx, b, true)
		Expect(drainWithDeadline(ctx, a, c, b, 5*time.Second)).To(HaveOccurred())

		b.stop()
		Eventually(func(g Gomega) {
			st, err := bReplica.client().GetSelfState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(st.Master).To(BeTrue(), "replica not promoted yet")
		}).WithTimeout(time.Minute).WithPolling(time.Second).Should(Succeed())
		// The import task re-resolves its source to the new owner and completes.
		ac := goredis.NewClient(&goredis.Options{Addr: a.addr()})
		defer func() { _ = ac.Close() }()
		Eventually(func(g Gomega) {
			res, err := ac.Do(ctx, "CLUSTER", "MIGRATION", "STATUS", "ALL").Result()
			g.Expect(err).NotTo(HaveOccurred())
			out := fmt.Sprint(res)
			g.Expect(out).To(ContainSubstring("completed"))
			g.Expect(out).NotTo(ContainSubstring("in_progress"))
		}).WithTimeout(time.Minute).WithPolling(time.Second).Should(Succeed())
		expectDrained(ctx, a, c, bReplica)
	})
})

// Without replicas nothing takes the slots of a dead source over, and its import fails until the node comes back: in a
// chaos soak one was retried about 5900 times in three hours, and a task like that completes, moving slots that no
// operation asked to move, whenever the node returns (redkey-robin#153). These specs run Robin's sweep of the tasks
// whose other end is gone against real Redis, with a short limit.
var _ = Describe("Slot migration tasks whose source is gone (real Redis)", Label("redis"), func() {
	ctx := context.Background()

	// noReplicaCluster forms three persistent primaries without replicas, with the debug command for the fail point.
	noReplicaCluster := func() (a, b, c *redisServer) {
		GinkgoHelper()
		requireRedisBinaries()
		a = startUpgradeServer("a", false, "enable-debug-command yes")
		b = startUpgradeServer("b", false, "enable-debug-command yes")
		c = startUpgradeServer("c", false, "enable-debug-command yes")
		formRedisCluster(ctx, a, b, c)
		writeRedisKeys(ctx, a, asmKeys)
		return a, b, c
	}
	openTasks := func(s *redisServer) []redis.MigrationTask {
		GinkgoHelper()
		tasks, err := s.client().ClusterMigrationTasks(ctx)
		Expect(err).NotTo(HaveOccurred())
		var open []redis.MigrationTask
		for _, t := range tasks {
			if !t.Terminal() {
				open = append(open, t)
			}
		}
		return open
	}

	It("cancels an import whose source is gone, and the slots stay put when the source comes back", func() {
		a, b, c := noReplicaCluster()
		bID := b.id(ctx)
		slotsBefore, err := b.client().CountSlotsForNode(ctx, bID)
		Expect(err).NotTo(HaveOccurred())

		// A drain of b whose redis-cli is cut short, as when Robin restarts, and b deleted in the middle of it.
		stallHandoff(ctx, b, true)
		Expect(drainWithDeadline(ctx, a, c, b, 5*time.Second)).To(HaveOccurred())
		b.stop()
		Eventually(func(g Gomega) {
			tasks, err := a.client().ClusterMigrationTasks(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(tasks).To(ContainElement(HaveField("State", "failed")))
		}).WithTimeout(30 * time.Second).WithPolling(time.Second).Should(Succeed())

		sweeper := reconciler.NewOrphanMigrations(3*time.Second, nil)
		var cancelled []redis.MigrationTask
		Eventually(func() []redis.MigrationTask {
			cancelled = append(cancelled, sweeper.Sweep(ctx, []string{a.addr(), c.addr()}, "")...)
			return cancelled
		}).WithTimeout(30 * time.Second).WithPolling(time.Second).ShouldNot(BeEmpty())
		Expect(cancelled[0].Source).To(Equal(bID))
		Expect(openTasks(a)).To(BeEmpty())
		Expect(openTasks(c)).To(BeEmpty())

		// b comes back on its volume, with its ID and its slots: nothing moves them by itself any more.
		b.start()
		waitRedisConverged(ctx, a, b, c)
		Consistently(func() int {
			n, err := b.client().CountSlotsForNode(ctx, bID)
			Expect(err).NotTo(HaveOccurred())
			return n
		}).WithTimeout(10 * time.Second).WithPolling(time.Second).Should(Equal(slotsBefore))

		// The drain that the operation retries finishes, and no key is lost.
		expectDrained(ctx, a, c, b)
	})

	It("does not cancel a task that is in progress, however long it takes", func() {
		a, b, c := noReplicaCluster()
		stallHandoff(ctx, b, true)
		Expect(drainWithDeadline(ctx, a, c, b, 5*time.Second)).To(HaveOccurred())
		Expect(openTasks(a)).NotTo(BeEmpty(), "the stalled handoff keeps the task open")

		sweeper := reconciler.NewOrphanMigrations(time.Second, nil)
		Consistently(func() []redis.MigrationTask {
			return sweeper.Sweep(ctx, []string{a.addr(), b.addr(), c.addr()}, "")
		}).WithTimeout(10 * time.Second).WithPolling(time.Second).Should(BeEmpty())

		stallHandoff(ctx, b, false)
		expectDrained(ctx, a, c, b)
	})
})

// A destination that restarts loses the import task, which lives in memory, and the migration that its source keeps
// stays `failed` with no retries for ever: Robin took it for a migration in progress and refused every rebalance, for
// 16 minutes in a chaos soak (redkey-robin#207). The sweep cancels it, on the source, once the destination has not
// listed it for the limit, and leaves alone the tasks that the destination does list.
var _ = Describe("A slot migration whose destination lost it (real Redis)", Label("redis"), func() {
	ctx := context.Background()

	It("cancels the failed migration of the source and the drain that is retried finishes", func() {
		requireRedisBinaries()
		a := startUpgradeServer("a", false, "enable-debug-command yes")
		b := startUpgradeServer("b", false, "enable-debug-command yes")
		c := startUpgradeServer("c", false, "enable-debug-command yes")
		formRedisCluster(ctx, a, b, c)
		writeRedisKeys(ctx, a, asmKeys)
		servers := map[string]*redisServer{a.id(ctx): a, b.id(ctx): b, c.id(ctx): c}

		// A drain of b whose redis-cli is cut short, as when Robin restarts: the task stays open at the handoff.
		stallHandoff(ctx, b, true)
		Expect(drainWithDeadline(ctx, a, c, b, 5*time.Second)).To(HaveOccurred())
		var task redis.MigrationTask
		Eventually(func(g Gomega) {
			tasks, err := b.client().ClusterMigrationTasks(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			for _, t := range tasks {
				if t.Operation == "migrate" && !t.Terminal() {
					task = t
				}
			}
			g.Expect(task.ID).NotTo(BeEmpty(), "b has no migration in progress")
		}).WithTimeout(30 * time.Second).WithPolling(time.Second).Should(Succeed())
		dest := servers[task.Dest]
		Expect(dest).NotTo(BeNil(), "the destination of the task is not one of the nodes")

		// The destination restarts on its volume, with its ID and without its tasks.
		dest.stop()
		dest.start()
		waitRedisConverged(ctx, a, b, c)
		Eventually(func(g Gomega) {
			tasks, err := b.client().ClusterMigrationTasks(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(tasks).To(ContainElement(SatisfyAll(HaveField("ID", task.ID), HaveField("State", "failed"))))
		}).WithTimeout(30 * time.Second).WithPolling(time.Second).Should(Succeed())
		lost, err := dest.client().ClusterMigrationTasks(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(lost).To(BeEmpty(), "the restarted destination remembers no task")

		sweeper := reconciler.NewOrphanMigrations(3*time.Second, nil)
		var cancelled []redis.MigrationTask
		Eventually(func() []redis.MigrationTask {
			cancelled = append(cancelled, sweeper.Sweep(ctx, []string{a.addr(), b.addr(), c.addr()}, "")...)
			return cancelled
		}).WithTimeout(30 * time.Second).WithPolling(time.Second).ShouldNot(BeEmpty())
		Expect(cancelled).To(HaveLen(1))
		Expect(cancelled[0].ID).To(Equal(task.ID))

		// Nothing is left open, so the drain that the operation retries is not refused, and no key is lost.
		stallHandoff(ctx, b, false)
		expectDrained(ctx, a, c, b)
	})
})
