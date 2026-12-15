// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/reconciler"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// The Redis container of an ephemeral pod that is restarted in the same pod (a crash, an OOM kill)
// keeps the IP and loses nodes.conf, so the node comes back at the same address with a new node ID.
// Redis answers that by keeping the old ID but clearing its address (the entry is flagged noaddr): a
// node without an address is never pinged, so it is never marked as failing and its replica never
// takes its slots over. The restarted node's own view does not even contain the old ID.

const restartedKeys = 500

type replicaMode int

const (
	noReplica replicaMode = iota
	syncedReplica
	unsyncedReplica
)

// crashAndRestart kills the node without letting it shut down and starts it again at the same
// address with no state, as the kubelet does with the container of an ephemeral pod.
func crashAndRestart(s *redisServer) {
	GinkgoHelper()
	Expect(s.cmd.Process.Kill()).To(Succeed())
	_ = s.cmd.Wait()
	s.cmd = nil
	if err := os.Remove(filepath.Join(s.dir, "nodes.conf")); err != nil && !errors.Is(err, os.ErrNotExist) {
		Fail("removing nodes.conf: " + err.Error())
	}
	s.start()
}

// viewOf returns the CLUSTER NODES of a node.
func viewOf(ctx context.Context, s *redisServer) []redis.ClusterNode {
	GinkgoHelper()
	nodes, err := s.client().GetClusterNodes(ctx)
	Expect(err).NotTo(HaveOccurred())
	return nodes
}

func knows(nodes []redis.ClusterNode, id string) (redis.ClusterNode, bool) {
	for _, n := range nodes {
		if n.ID == id {
			return n, true
		}
	}
	return redis.ClusterNode{}, false
}

// healEphemeral runs one pass of membership healing of an ephemeral cluster with the given node as
// the first one, which is the seed it reads the cluster from.
func healEphemeral(ctx context.Context, seed *redisServer, others ...*redisServer) bool {
	GinkgoHelper()
	logger := slog.New(slog.NewTextHandler(GinkgoWriter, &slog.HandlerOptions{Level: slog.LevelDebug}))
	hr := reconciler.NewHealthReconciler(nil, func(addr, password string) *redis.Client {
		return redis.NewClient(addr, password)
	}, config.NewRuntimeConfig(), logger)
	live := make([]health.Node, 0, 1+len(others))
	live = append(live, health.Node{Name: seed.name, Addr: seed.addr()})
	for _, o := range others {
		live = append(live, health.Node{Name: o.name, Addr: o.addr()})
	}
	changed, err := hr.HealMembership(ctx, live, "", false, true)
	Expect(err).NotTo(HaveOccurred())
	return changed
}

var _ = Describe("Membership healing of an ephemeral primary restarted at the same address", func() {
	type cluster struct {
		restarted, b, c, replica *redisServer
		oldID                    string
		// oldSlots are the slots the old ID owned when the other nodes flagged it noaddr.
		oldSlots string
	}

	// build forms three primaries (and a replica of the first unless noReplica), writes keys, and
	// restarts the first one with a new identity. It returns once the other nodes flag the old ID as
	// noaddr while it still owns its slots. An unsyncedReplica never completes its first full
	// synchronization, which the primary delays for good: it is what a replica that had just been
	// attached holds when the primary restarts.
	build := func(ctx context.Context, replica replicaMode) cluster {
		GinkgoHelper()
		requireRedisBinaries()
		withReplica := replica != noReplica
		var primaryConf []string
		if replica == unsyncedReplica {
			primaryConf = []string{"repl-diskless-sync-delay 600"}
		}
		cl := cluster{
			restarted: startUpgradeServer("restarted", true, primaryConf...),
			b:         startUpgradeServer("b", true),
			c:         startUpgradeServer("c", true),
		}
		formRedisCluster(ctx, cl.restarted, cl.b, cl.c)
		if withReplica {
			cl.replica = startUpgradeServer("replica", true)
			meetRedis(ctx, cl.restarted, cl.replica)
			waitRedisConverged(ctx, cl.restarted, cl.b, cl.c, cl.replica)
			Expect(cl.replica.client().ClusterReplicate(ctx, cl.restarted.id(ctx))).To(Succeed())
			if replica == syncedReplica {
				eventuallyRedis(func(g Gomega) {
					link, err := cl.replica.client().GetReplicaLink(ctx)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(link.LinkUp).To(BeTrue())
				})
			}
		}
		writeRedisKeys(ctx, cl.b, restartedKeys)

		cl.oldID = cl.restarted.id(ctx)
		crashAndRestart(cl.restarted)
		Expect(cl.restarted.id(ctx)).NotTo(Equal(cl.oldID), "the restarted node must have a new identity")
		meetRedis(ctx, cl.b, cl.restarted)

		eventuallyRedis(func(g Gomega) {
			ghost, ok := knows(viewOf(ctx, cl.b), cl.oldID)
			g.Expect(ok).To(BeTrue(), "the old ID disappeared from the view of b")
			g.Expect(ghost.Flags).To(ContainSubstring("noaddr"))
			g.Expect(redis.OwnsSlots(ghost.Slots)).To(BeTrue(), "the old ID no longer owns slots")
			cl.oldSlots = ghost.Slots
		})
		if withReplica {
			Expect(cl.replica.state(ctx).IsReplica).To(BeTrue(), "Redis must not have promoted the replica by itself")
		}
		// The restarted node's own view does not know the old ID: the state that hid it from Robin.
		_, known := knows(viewOf(ctx, cl.restarted), cl.oldID)
		Expect(known).To(BeFalse())
		return cl
	}

	// heal runs membership healing, with the first node as the seed, until it stops changing the
	// cluster.
	heal := func(ctx context.Context, cl cluster, seedFirst bool) {
		GinkgoHelper()
		seed := cl.restarted
		others := []*redisServer{cl.b, cl.c}
		if !seedFirst {
			seed, others = cl.b, []*redisServer{cl.c, cl.restarted}
		}
		if cl.replica != nil {
			others = append(others, cl.replica)
		}
		for range 6 {
			if !healEphemeral(ctx, seed, others...) {
				break
			}
		}
	}

	for _, seedFirst := range []bool{true, false} {
		seedName := "a peer that sees it"
		if seedFirst {
			seedName = "the restarted node"
		}

		It("promotes the replica and forgets the old ID, with "+seedName+" as the seed", func() {
			ctx := context.Background()
			cl := build(ctx, syncedReplica)
			heal(ctx, cl, seedFirst)

			eventuallyRedis(func(g Gomega) {
				st, err := cl.replica.client().GetNodeState(ctx)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(st.IsReplica).To(BeFalse(), "the replica was not promoted")
				g.Expect(st.OwnsSlots).To(BeTrue(), "the promoted replica does not own the slots")
				for _, s := range []*redisServer{cl.b, cl.c, cl.restarted, cl.replica} {
					_, ok := knows(viewOf(ctx, s), cl.oldID)
					g.Expect(ok).To(BeFalse(), "%s still knows the old ID", s.name)
				}
			})
			expectRedisKeysReadable(ctx, cl.b, restartedKeys)
		})

		It("moves a replica that holds no data off the old ID and forgets it, with "+seedName+" as the seed", func() {
			ctx := context.Background()
			cl := build(ctx, unsyncedReplica)
			heal(ctx, cl, seedFirst)

			eventuallyRedis(func(g Gomega) {
				for _, s := range []*redisServer{cl.b, cl.c, cl.restarted, cl.replica} {
					_, ok := knows(viewOf(ctx, s), cl.oldID)
					g.Expect(ok).To(BeFalse(), "%s still knows the old ID", s.name)
				}
				info, err := cl.b.client().GetClusterInfo(ctx)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(info.Raw()["cluster_slots_assigned"]).To(Equal("16384"), "the slots of the lost primary are not covered")
			})
			live := map[string]bool{}
			for _, s := range []*redisServer{cl.b, cl.c, cl.restarted} {
				live[s.id(ctx)] = true
			}
			for _, cn := range viewOf(ctx, cl.replica) {
				if strings.Contains(cn.Flags, "myself") {
					Expect(cn.Flags).To(ContainSubstring("slave"))
					Expect(live).To(HaveKey(cn.Primary), "the replica must follow a live primary")
				}
			}
		})

		It("forgets the old ID and covers its slots when there is no replica, with "+seedName+" as the seed", func() {
			ctx := context.Background()
			cl := build(ctx, noReplica)
			heal(ctx, cl, seedFirst)

			eventuallyRedis(func(g Gomega) {
				for _, s := range []*redisServer{cl.b, cl.c, cl.restarted} {
					_, ok := knows(viewOf(ctx, s), cl.oldID)
					g.Expect(ok).To(BeFalse(), "%s still knows the old ID", s.name)
				}
				info, err := cl.b.client().GetClusterInfo(ctx)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(info.Raw()["cluster_slots_assigned"]).To(Equal("16384"), "the slots of the lost primary are not covered")
			})

			// The slots go to the empty node that took the place of the lost primary, as they were: the same
			// range, not a slot at a time over every primary as redis-cli --cluster fix would leave them.
			eventuallyRedis(func(g Gomega) {
				node, ok := knows(viewOf(ctx, cl.b), cl.restarted.id(ctx))
				g.Expect(ok).To(BeTrue(), "b does not know the restarted node")
				want, err := redis.ParseSlotRanges(cl.oldSlots)
				g.Expect(err).NotTo(HaveOccurred())
				got, err := redis.ParseSlotRanges(node.Slots)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(got).To(Equal(want), "the restarted node owns %q, the lost primary owned %q", node.Slots, cl.oldSlots)
			})
		})
	}
})
