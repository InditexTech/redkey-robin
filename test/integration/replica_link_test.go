// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	goredis "github.com/redis/go-redis/v9"

	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// A replica whose link to its primary is down holds no complete copy of its shard, yet the cluster
// lists it as a replica of the right primary and every other check passes. These specs run Robin's
// replica link check and the CLUSTER REPLICATE it re-attaches with against real Redis.
//
// The replica runs with cluster-replica-no-failover so it stays a replica while its primary is down
// (otherwise Redis promotes it and there is no link to check).

const replicaLinkKeys = 1000

// linkCluster forms three primaries (so Redis has the majority it needs) and a replica of b.
func linkCluster(ctx context.Context) (a, b, c, replica *redisServer) {
	GinkgoHelper()
	requireRedisBinaries()
	a = startUpgradeServer("a", false)
	b = startUpgradeServer("b", false)
	c = startUpgradeServer("c", false)
	replica = startUpgradeServer("replica", false, "cluster-replica-no-failover yes")
	formRedisCluster(ctx, a, b, c)
	meetRedis(ctx, a, replica)
	waitRedisConverged(ctx, a, b, c, replica)
	Expect(replica.client().ClusterReplicate(ctx, b.id(ctx))).To(Succeed())
	eventuallyRedis(func(g Gomega) {
		link, err := replica.client().GetReplicaLink(ctx)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(link.LinkUp).To(BeTrue())
	})
	writeRedisKeys(ctx, a, replicaLinkKeys)
	return a, b, c, replica
}

func linkChecker() *health.Checker {
	return health.NewChecker(nil, func(addr, password string) health.ClusterClient {
		return redis.NewClient(addr, password)
	}, 5*time.Second)
}

func checkLinks(ctx context.Context, checker *health.Checker, servers ...*redisServer) *health.Report {
	GinkgoHelper()
	nodes := make([]health.Node, 0, len(servers))
	for _, s := range servers {
		if s.cmd != nil {
			nodes = append(nodes, health.Node{Name: s.name, Addr: s.addr()})
		}
	}
	report, _ := checker.Check(ctx, nodes, "", 3, 1)
	Expect(report).NotTo(BeNil())
	return report
}

// moveTo restarts a stopped node on another port with the same data directory: the node keeps its ID
// and its data, like a pod that comes back with the same volume and another IP.
func moveTo(s *redisServer, port int) {
	GinkgoHelper()
	conf := filepath.Join(s.dir, "redis.conf")
	raw, err := os.ReadFile(conf)
	Expect(err).NotTo(HaveOccurred())
	updated := regexp.MustCompile(`(?m)^port \d+$`).ReplaceAllString(string(raw), fmt.Sprintf("port %d", port))
	Expect(os.WriteFile(conf, []byte(updated), 0o600)).To(Succeed())
	s.port = port
	s.start()
}

var _ = Describe("Replica link health (real Redis)", Label("redis"), func() {
	ctx := context.Background()

	It("sees a linked replica as healthy and one whose primary is down as unlinked", func() {
		a, b, c, replica := linkCluster(ctx)
		checker := linkChecker()
		Expect(checkLinks(ctx, checker, a, b, c, replica).ReplicaLinksOK).To(BeTrue())

		b.stop()
		var report *health.Report
		Eventually(func() bool {
			report = checkLinks(ctx, checker, a, c, replica)
			return report.ReplicaLinksOK
		}).WithTimeout(redisConvergeWait).WithPolling(time.Second).Should(BeFalse())
		Expect(report.Healthy).To(BeFalse(), "an unlinked replica must make the cluster unhealthy")
		Expect(report.UnlinkedReplicas).To(HaveLen(1))
		Expect(report.UnlinkedReplicas[0].MasterID).NotTo(BeEmpty())
		Expect(report.UnlinkedReplicas[0].Stale).To(BeFalse(),
			"the primary has not moved: its address is still the one followed")

		// The primary comes back where it was: the replica reconnects by itself.
		b.start()
		Eventually(func() bool { return checkLinks(ctx, checker, a, b, c, replica).ReplicaLinksOK }).
			WithTimeout(redisConvergeWait).WithPolling(time.Second).Should(BeTrue())
	})

	// With real redis-server processes on loopback Redis usually reconnects the replica by itself when
	// its primary comes back on another address. In Kubernetes a replica has been observed to keep
	// following the IP of the previous pod of its primary for as long as the cluster ran, with the
	// right address in its own cluster view; that state is not reproducible here, so the decision to
	// re-attach it is covered by unit tests and by the chaos soak. This spec checks the outcome Robin
	// guarantees: a replica whose primary moved ends linked, following the new address, with its data,
	// re-attached once if it did not recover within the grace period.
	It("ends with a linked replica that follows the new address of a primary that moved", func() {
		a, b, c, replica := linkCluster(ctx)
		checker := linkChecker()
		primaryID := b.id(ctx)

		b.stop()
		moveTo(b, freeRedisPort())
		Expect(b.id(ctx)).To(Equal(primaryID), "the primary must keep its node ID")
		waitRedisConverged(ctx, a, b, c, replica)

		recovered := func() bool { return checkLinks(ctx, checker, a, b, c, replica).ReplicaLinksOK }
		if !Eventually(recovered).WithTimeout(20 * time.Second).WithPolling(time.Second).Should(BeTrue()) {
			// Not recovered by itself: re-attach once, as the health reconciler does after its grace period.
			report := checkLinks(ctx, checker, a, b, c, replica)
			Expect(report.UnlinkedReplicas).NotTo(BeEmpty())
			GinkgoWriter.Printf("Redis did not reconnect the replica by itself: re-attaching it\n")
			Expect(replica.client().ClusterReplicate(ctx, report.UnlinkedReplicas[0].MasterID)).To(Succeed())
			Eventually(recovered).WithTimeout(redisConvergeWait).WithPolling(time.Second).Should(BeTrue())
		}

		link, err := replica.client().GetReplicaLink(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(link.MasterPort).To(Equal(b.port), "the replica must follow the new address of its primary")
		expectRedisKeysReadable(ctx, a, replicaLinkKeys)
	})

	It("keeps the data when a linked replica is re-attached to the primary it already follows", func() {
		a, b, c, replica := linkCluster(ctx)
		checker := linkChecker()
		before, err := replica.client().GetClusterNodes(ctx)
		Expect(err).NotTo(HaveOccurred())

		Expect(replica.client().ClusterReplicate(ctx, b.id(ctx))).To(Succeed())

		Eventually(func() bool { return checkLinks(ctx, checker, a, b, c, replica).ReplicaLinksOK }).
			WithTimeout(redisConvergeWait).WithPolling(time.Second).Should(BeTrue())
		after, err := replica.client().GetClusterNodes(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(after).To(HaveLen(len(before)))
		offset, synced, err := replica.client().ReplicaSyncedOffset(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(synced).To(BeTrue(), "the replica must hold a complete copy after the re-attach (offset %d)", offset)
	})

	// redkey-robin#200: a node that was a primary, with replication history of its own, and is pointed at a primary that
	// is already down never connects to it. It has copied nothing, yet its INFO replication looked like the one of a
	// synchronized replica, with a higher offset than the real one, and Robin promoted it with a takeover when the
	// primary died: the real replicas resynchronized from it and lost the shard (run 50688103446).
	It("does not take for synchronized a former primary that was pointed at a primary that is down", func() {
		a, b, c, replica := linkCluster(ctx)
		// It pings its replicas every second, so that its offset moves with no keys (it owns no slots).
		fresh := startUpgradeServer("fresh", false, "repl-ping-replica-period 1")
		witness := startUpgradeServer("witness", false)
		meetRedis(ctx, a, fresh)
		meetRedis(ctx, a, witness)
		waitRedisConverged(ctx, a, b, c, replica, fresh, witness)

		By("giving the node an offset of its own history: it is the primary of a replica for a while")
		Expect(witness.client().ClusterReplicate(ctx, fresh.id(ctx))).To(Succeed())
		var historyOffset int64
		eventuallyRedis(func(g Gomega) {
			link, err := witness.client().GetReplicaLink(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(link.LinkUp).To(BeTrue())
			historyOffset = masterReplOffset(ctx, fresh)
			g.Expect(historyOffset).To(BeNumerically(">", 0), "the node has not replicated anything yet")
		})
		witness.stop()

		By("stopping the primary of the real replica and pointing the former primary at it")
		primaryID := b.id(ctx)
		b.stop()
		Expect(fresh.client().ClusterReplicate(ctx, primaryID)).To(Succeed())

		eventuallyRedis(func(g Gomega) {
			link, err := replica.client().GetReplicaLink(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(link.LinkUp).To(BeFalse(), "the primary is down")
			offset, synced, err := replica.client().ReplicaSyncedOffset(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(synced).To(BeTrue(), "the replica that lost its primary holds a complete copy (offset %d)", offset)

			freshOffset, freshSynced, err := fresh.client().ReplicaSyncedOffset(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(freshOffset).To(BeNumerically(">", 0), "the node keeps the offset of its own history")
			g.Expect(freshSynced).To(BeFalse(), "a node that never connected to its primary copied nothing")
		})
	})

	// redkey-robin#211: a replica that followed the primary of another shard, with a full copy of that shard, and was
	// pointed at a primary that is down a moment ago looks synchronized: it was connected, and its offset (of the
	// stream of the other shard) was higher than the one of the real replica. Robin promoted it with a takeover when
	// the primary was declared failed, the real replica resynchronized from it and the shard was served with the data
	// of another one (run 51038707146).
	It("does not promote a replica that holds the data of another shard when the primary of a shard dies", func() {
		a, b, c, replica := linkCluster(ctx)
		foreign := startUpgradeServer("foreign", false, "cluster-replica-no-failover yes")
		meetRedis(ctx, a, foreign)
		waitRedisConverged(ctx, a, b, c, replica, foreign)

		By("giving a a full copy in foreign and a longer replication stream than the one of b")
		Expect(foreign.client().ClusterReplicate(ctx, a.id(ctx))).To(Succeed())
		raw := goredis.NewClient(&goredis.Options{Addr: a.addr()})
		DeferCleanup(func() { _ = raw.Close() })
		for i, written := 0, 0; written < 500 && i < 20000; i++ {
			if raw.Set(ctx, fmt.Sprintf("own-key-%d", i), i, 0).Err() == nil { // a MOVED error is a slot of another primary
				written++
			}
		}
		eventuallyRedis(func(g Gomega) {
			state, err := foreign.client().ReplicaState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(state.Synced).To(BeTrue())
			g.Expect(masterReplOffset(ctx, a)).To(BeNumerically(">", masterReplOffset(ctx, b)),
				"the offset of the stream of a must be higher than the one of b")
		})
		bIDs, err := b.client().ReplicationIDs(ctx)
		Expect(err).NotTo(HaveOccurred())
		aIDs, err := a.client().ReplicationIDs(ctx)
		Expect(err).NotTo(HaveOccurred())

		By("stopping the primary b and pointing foreign at it")
		primaryID := b.id(ctx)
		b.stop()
		Expect(foreign.client().ClusterReplicate(ctx, primaryID)).To(Succeed())
		eventuallyRedis(func(g Gomega) {
			cns, err := a.client().GetClusterNodes(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			failed, followers := false, 0
			for _, cn := range cns {
				failed = failed || (cn.ID == primaryID && slices.Contains(strings.Split(cn.Flags, ","), "fail"))
				if cn.Primary == primaryID {
					followers++
				}
			}
			g.Expect(failed).To(BeTrue(), "b is not flagged as failed yet")
			g.Expect(followers).To(Equal(2), "the cluster must list both replicas as replicas of b")

			own, err := replica.client().ReplicaState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(own.Synced).To(BeTrue(), "the real replica holds a complete copy")
			g.Expect(own.ReplIDs).To(ContainElement(bIDs[0]))
			other, err := foreign.client().ReplicaState(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(other.Synced).To(BeTrue(), "it looks synchronized: it was connected, to another primary")
			g.Expect(other.ReplIDs).To(ContainElement(aIDs[0]), "foreign still holds the data of a")
			g.Expect(other.Offset).To(BeNumerically(">", own.Offset), "and its offset is higher")
		})

		By("running the promotion of the replicas of the primaries that are dead")
		hr := reconciler.NewHealthReconciler(nil, func(addr, password string) *redis.Client {
			return redis.NewClient(addr, password)
		}, config.NewRuntimeConfig(), slog.New(slog.NewTextHandler(GinkgoWriter, nil)))
		nodes := []health.Node{
			{Name: "a", Addr: a.addr()}, {Name: "c", Addr: c.addr()},
			{Name: "replica", Addr: replica.addr()}, {Name: "foreign", Addr: foreign.addr()},
		}
		promoted, err := hr.PromoteReplicasOfDeadPrimaries(ctx, nodes, "")
		Expect(err).NotTo(HaveOccurred())
		Expect(promoted).To(BeTrue(), "the real replica of b must be promoted")

		eventuallyRedis(func(g Gomega) {
			g.Expect(replica.state(ctx).IsReplica).To(BeFalse(), "the replica that holds the copy of b must be the new primary")
		})
		Expect(foreign.state(ctx).IsReplica).To(BeTrue(), "the replica that holds the data of a must not take the shard of b")
		expectRedisKeysReadable(ctx, a, replicaLinkKeys)
	})
})
