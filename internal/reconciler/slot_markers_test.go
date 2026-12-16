// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// The line of a node that holds an open slot (a migration interrupted, or in progress) lists its markers
// ("[100->-id]"). The slots it lists are still its own: the paths that remediate or vote on slot ownership
// used to drop the whole node when they met a marker, and acted on slots that already had an owner.

const (
	markerNodeA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	markerNodeB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	markerNodeC = "cccccccccccccccccccccccccccccccccccccccc"
)

// nodesLine is an entry of CLUSTER NODES for a master.
func nodesLine(id string, n *stubNode, myself bool, epoch int, slots string) string {
	flags := "master"
	if myself {
		flags = "myself,master"
	}
	return fmt.Sprintf("%s %s@1%d %s - 0 0 %d connected %s", id, n.addr(), n.port(), flags, epoch, slots)
}

func markerReconciler() *HealthReconciler {
	return NewHealthReconciler(nil, func(addr, password string) *redis.Client {
		return redis.NewClient(addr, password)
	}, config.NewRuntimeConfig(), slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestRemediateSlotCoverageKeepsTheSlotsOfANodeWithAnOpenSlot(t *testing.T) {
	a, b, c := startStubNode(t, markerNodeA), startStubNode(t, markerNodeB), startStubNode(t, markerNodeC)
	byAddr := map[string]*stubNode{"10.0.0.1:6379": a, "10.0.0.2:6379": b, "10.0.0.3:6379": c}
	hr := NewHealthReconciler(nil, func(addr, password string) *redis.Client {
		return redis.NewClient(byAddr[addr].addr(), password)
	}, config.NewRuntimeConfig(), slog.New(slog.NewTextHandler(io.Discard, nil)))

	report := &health.Report{ClusterNodes: []redis.ClusterNode{
		{ID: markerNodeA, IP: "10.0.0.1", Flags: "myself,master", Slots: "0-5460 [100->-" + markerNodeB + "]"},
		{ID: markerNodeB, IP: "10.0.0.2", Flags: "master", Slots: "5461-10921 [100-<-" + markerNodeA + "]"},
		{ID: markerNodeC, IP: "10.0.0.3", Flags: "master", Slots: "10922-16383"},
	}}

	if err := hr.remediateSlotCoverage(context.Background(), report, nil, ""); err != nil {
		t.Fatal(err)
	}
	for name, n := range map[string]*stubNode{"a": a, "b": b, "c": c} {
		if got := n.commandsOf("CLUSTER ADDSLOTS"); len(got) != 0 {
			t.Errorf("node %s got ADDSLOTS for slots that are owned: %v", name, got)
		}
	}
}

// setSlotOwners returns, for every CLUSTER SETSLOT <slot> NODE <id> the node got, the owner it was told.
func setSlotOwners(n *stubNode) map[string]bool {
	owners := map[string]bool{}
	for _, args := range n.commandsOf("CLUSTER SETSLOT") {
		if len(args) >= 5 && strings.EqualFold(args[3], "NODE") {
			owners[args[4]] = true
		}
	}
	return owners
}

func TestResolveSlotDisagreementCountsTheVoteOfANodeWithAnOpenSlot(t *testing.T) {
	a := startStubNode(t, markerNodeA)
	a.nodes = nodesLine(markerNodeA, a, true, 5, "0-100 [50->-"+markerNodeB+"]") + "\n"

	hr := markerReconciler()
	disputed := make([]int, 101)
	for i := range disputed {
		disputed[i] = i
	}
	if err := hr.resolveSlotDisagreement(context.Background(), []health.Node{{Name: "a", Addr: a.addr()}}, "", disputed); err != nil {
		t.Fatalf("the node that owns the slots must be found as their owner: %v", err)
	}
	if owners := setSlotOwners(a); len(owners) != 1 || !owners[markerNodeA] {
		t.Fatalf("the slots must be handed to the node that owns them, got %v", owners)
	}
}

func TestResolveConfigDisagreementCountsTheVoteOfANodeWithAnOpenSlot(t *testing.T) {
	a, b := startStubNode(t, markerNodeA), startStubNode(t, markerNodeB)
	// a has the highest epoch and an open slot; b still lists the slots 0-100 as its own, and sees a without them.
	a.nodes = nodesLine(markerNodeA, a, true, 5, "0-100 [50->-"+markerNodeB+"]") + "\n" +
		nodesLine(markerNodeB, b, false, 3, "101-200") + "\n"
	b.nodes = nodesLine(markerNodeB, b, true, 3, "0-200") + "\n" +
		nodesLine(markerNodeA, a, false, 5, "") + "\n"

	hr := markerReconciler()
	nodes := []health.Node{{Name: "a", Addr: a.addr()}, {Name: "b", Addr: b.addr()}}
	if err := hr.resolveConfigDisagreement(context.Background(), nodes, ""); err != nil {
		t.Fatalf("the disagreement must be found: %v", err)
	}
	for name, n := range map[string]*stubNode{"a": a, "b": b} {
		if owners := setSlotOwners(n); len(owners) != 1 || !owners[markerNodeA] {
			t.Errorf("node %s must be told that the node with the highest epoch owns the slots, got %v", name, owners)
		}
	}
}
