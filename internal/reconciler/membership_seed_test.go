// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// blackholeAddr is an address from the range reserved for documentation (TEST-NET-1), to which nothing answers: a
// connection to it does not fail at once, it waits for the dial timeout, as one to the address of a pod that is
// gone does. Where there is no route to it the dial fails at once, and the test only checks the healing.
const blackholeAddr = "192.0.2.1:6379"

func newMembershipHealer() *HealthReconciler {
	return NewHealthReconciler(nil, func(addr, password string) *redis.Client {
		return redis.NewClient(addr, password)
	}, config.NewRuntimeConfig(), slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// seedListingAFailingNode starts a seed whose view lists a failing node that answers with another ID: a ghost
// that membership healing must forget.
func seedListingAFailingNode(t *testing.T) *stubNode {
	t.Helper()
	victim := startStubNode(t, otherNodeID)
	seed := startStubNode(t, seedNodeID)
	victimPort := strconv.Itoa(victim.port())
	seed.nodes = strings.Join([]string{
		fmt.Sprintf("%s %s myself,master - 0 0 1 connected 0-16383", seedNodeID, seed.addr()+"@1"+strconv.Itoa(seed.port())),
		fmt.Sprintf("%s %s@1%s slave,fail %s 0 1 1 disconnected", victimNodeID, victim.addr(), victimPort, seedNodeID),
	}, "\n") + "\n"
	return seed
}

// The first pod of the list is the one that was just lost, so its address does not answer: the healing must go
// on from a node that does and not wait on the dead one for the dial timeouts of its client, which ended the
// cycle with an error after ~25 s (redkey-robin#128).
func TestHealMembershipDoesNotNeedTheFirstNodeToAnswer(t *testing.T) {
	seed := seedListingAFailingNode(t)

	start := time.Now()
	_, err := newMembershipHealer().HealMembership(context.Background(),
		[]health.Node{{Name: "dead", Addr: blackholeAddr}, {Name: "seed", Addr: seed.addr()}}, "", false, true)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("a node that does not answer must not fail the healing: %v", err)
	}
	if got := seed.forgotten(); len(got) != 1 || got[0] != victimNodeID {
		t.Fatalf("the ghost was not forgotten from the node that answers: %v", got)
	}
	// One timeout to find out that the node does not answer, one more for the forget that is also sent to it, and
	// the wait for the gossip that follows a change.
	if limit := 2*membershipPeerOpTimeout + config.NewRuntimeConfig().ClusterMeetWait() + 2*time.Second; elapsed > limit {
		t.Errorf("the healing took %s with a dead node first, want at most %s", elapsed.Round(100*time.Millisecond), limit)
	}
}

// startHungNode starts a server that accepts connections and never answers, like a Redis whose event loop is
// blocked, and returns its address.
func startHungNode(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
		}
	}()
	return ln.Addr().String()
}

// A pod whose Redis hangs is a live pod that the cluster does not list once it is forgotten. Meeting it changed the
// membership in every cycle, which ended the cycle before the upgrade could recycle that pod, and each call to it
// waited for the client's timeouts instead of the deadline of the healing (redkey-robin#146).
func TestHealMembershipDoesNotMeetNorWaitForANodeThatDoesNotAnswer(t *testing.T) {
	// The healing tells the nodes apart by IP, and the seed is reached as localhost so that the hung node, at
	// 127.0.0.1, is not taken for it: the seed lists itself without an address, as a node that never learned its
	// IP does, and the healing gives it the one it was reached at.
	seed := startStubNode(t, seedNodeID)
	seed.nodes = fmt.Sprintf("%s :%d@1%d myself,master - 0 0 1 connected 0-16383\n", seedNodeID, seed.port(), seed.port())
	seedAddr := fmt.Sprintf("localhost:%d", seed.port())
	hung := startHungNode(t)

	start := time.Now()
	changed, err := newMembershipHealer().HealMembership(context.Background(),
		[]health.Node{{Name: "seed", Addr: seedAddr}, {Name: "hung", Addr: hung}}, "", true, true)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatal(err)
	}
	if changed || len(seed.commandsOf("CLUSTER MEET")) > 0 {
		t.Errorf("a node that does not answer was met (changed=%v)", changed)
	}
	if limit := membershipPeerOpTimeout + 2*time.Second; elapsed > limit {
		t.Errorf("the healing took %s with a hung node, want at most %s", elapsed.Round(100*time.Millisecond), limit)
	}
}

// A node that was reset to be promoted to an empty primary keeps its ID and lists only itself, while the seed and the
// rest of the nodes still list it. If Robin stops before it meets the node nothing does, and the cluster stays split
// in two views for as long as it lives (redkey-robin#203). The scale-up heals without meeting the pods that are not in
// the cluster (meetMissing false), and it must meet this one too: the seed already lists it.
func TestHealMembershipMeetsAMemberThatListsNoOtherNode(t *testing.T) {
	for _, meetMissing := range []bool{true, false} {
		t.Run(fmt.Sprintf("meetMissing=%v", meetMissing), func(t *testing.T) {
			seed, reset := startStubNode(t, seedNodeID), startStubNode(t, victimNodeID)
			// The seed is reached as localhost so that the node at 127.0.0.1 is not taken for it, since the healing
			// tells the nodes apart by IP.
			seed.nodes = fmt.Sprintf("%s :%d@1%d myself,master - 0 0 1 connected 0-16383\n%s %s@1%d master - 0 1 1 connected\n",
				seedNodeID, seed.port(), seed.port(), victimNodeID, reset.addr(), reset.port())
			reset.nodes = fmt.Sprintf("%s :%d@1%d myself,master - 0 0 0 connected\n", victimNodeID, reset.port(), reset.port())

			changed, err := fastMembershipHealer().HealMembership(context.Background(),
				[]health.Node{{Name: "seed", Addr: fmt.Sprintf("localhost:%d", seed.port())}, {Name: "reset", Addr: reset.addr()}},
				"", meetMissing, true)
			if err != nil {
				t.Fatal(err)
			}

			meets := seed.commandsOf("CLUSTER MEET")
			if !changed || len(meets) != 1 || meets[0][2] != "127.0.0.1" {
				t.Errorf("the node that lists no other node was not met from the seed: changed=%v, CLUSTER MEET %v", changed, meets)
			}
		})
	}
}

// The node that lists its peers is left alone: meeting is for the nodes that are cut off.
func TestHealMembershipDoesNotMeetAMemberThatListsItsPeers(t *testing.T) {
	for _, meetMissing := range []bool{true, false} {
		t.Run(fmt.Sprintf("meetMissing=%v", meetMissing), func(t *testing.T) {
			seed, peer := startStubNode(t, seedNodeID), startStubNode(t, victimNodeID)
			seed.nodes = fmt.Sprintf("%s :%d@1%d myself,master - 0 0 1 connected 0-16383\n%s %s@1%d master - 0 1 1 connected\n",
				seedNodeID, seed.port(), seed.port(), victimNodeID, peer.addr(), peer.port())
			peer.nodes = fmt.Sprintf("%s :%d@1%d myself,master - 0 0 0 connected\n%s localhost:%d@1%d master - 0 1 1 connected\n",
				victimNodeID, peer.port(), peer.port(), seedNodeID, seed.port(), seed.port())

			changed, err := fastMembershipHealer().HealMembership(context.Background(),
				[]health.Node{{Name: "seed", Addr: fmt.Sprintf("localhost:%d", seed.port())}, {Name: "peer", Addr: peer.addr()}},
				"", meetMissing, true)
			if err != nil {
				t.Fatal(err)
			}

			if meets := seed.commandsOf("CLUSTER MEET"); changed || len(meets) > 0 {
				t.Errorf("a node that lists its peers was met: changed=%v, CLUSTER MEET %v", changed, meets)
			}
		})
	}
}

// The scale-up heals the membership with meetMissing false because its rebalance would hand slots to a pod that is
// met without a role: a pod that the seed does not list is not met, even when it lists no other node.
func TestHealMembershipWithoutMeetMissingDoesNotMeetAPodThatIsNotInTheCluster(t *testing.T) {
	seed, fresh := startStubNode(t, seedNodeID), startStubNode(t, victimNodeID)
	seed.nodes = fmt.Sprintf("%s :%d@1%d myself,master - 0 0 1 connected 0-16383\n", seedNodeID, seed.port(), seed.port())
	fresh.nodes = fmt.Sprintf("%s :%d@1%d myself,master - 0 0 0 connected\n", victimNodeID, fresh.port(), fresh.port())

	changed, err := fastMembershipHealer().HealMembership(context.Background(),
		[]health.Node{{Name: "seed", Addr: fmt.Sprintf("localhost:%d", seed.port())}, {Name: "fresh", Addr: fresh.addr()}},
		"", false, true)
	if err != nil {
		t.Fatal(err)
	}

	if meets := seed.commandsOf("CLUSTER MEET"); changed || len(meets) > 0 {
		t.Errorf("a pod that is not in the cluster was met: changed=%v, CLUSTER MEET %v", changed, meets)
	}
}

func fastMembershipHealer() *HealthReconciler {
	rc := config.NewRuntimeConfig()
	rc.SetFromRobinConfig(&redisv1.RobinConfig{Cluster: &redisv1.RobinConfigCluster{ClusterMeetWaitSeconds: intPtr(0)}})
	return NewHealthReconciler(nil, func(addr, password string) *redis.Client {
		return redis.NewClient(addr, password)
	}, rc, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestHealMembershipFailsWhenNoNodeAnswers(t *testing.T) {
	_, err := newMembershipHealer().HealMembership(context.Background(),
		[]health.Node{{Name: "a", Addr: "127.0.0.1:1"}, {Name: "b", Addr: "127.0.0.1:2"}}, "", false, true)

	if err == nil {
		t.Fatal("healing a cluster in which no node answers must fail")
	}
	if !strings.Contains(err.Error(), "any of the 2 nodes") {
		t.Errorf("the error must say that no node answered, got %v", err)
	}
}

func TestMoveToFront(t *testing.T) {
	got := moveToFront([]string{"a", "b", "c", "d"}, 2)
	if want := []string{"c", "a", "b", "d"}; !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if got := moveToFront([]string{"a", "b"}, 0); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("the first one stays first, got %v", got)
	}
	in := []string{"a", "b", "c"}
	moveToFront(in, 1)
	if !slices.Equal(in, []string{"a", "b", "c"}) {
		t.Errorf("the input must not change, got %v", in)
	}
}
