// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package layout

import (
	"reflect"
	"strings"
	"testing"

	"github.com/inditextech/redkey-robin/internal/redis"
)

func primary(id, slots string) Node { return Node{ID: id, Master: true, Slots: slots} }
func replica(id, of string) Node    { return Node{ID: id, MasterID: of} }

// canonicalP3R1 is a canonical cluster with 3 primaries and 1 replica per primary.
func canonicalP3R1() map[int]Node {
	return map[int]Node{
		0: primary("n0", "0-5460"),
		1: primary("n1", "5461-10922"),
		2: primary("n2", "10923-16383"),
		3: replica("n3", "n0"),
		4: replica("n4", "n1"),
		5: replica("n5", "n2"),
	}
}

func failover(ordinal int) Action { return Action{Kind: ActionFailover, Ordinal: ordinal} }
func replicate(ordinal int, target string) Action {
	return Action{Kind: ActionReplicate, Ordinal: ordinal, TargetID: target}
}

func TestPlanCanonical(t *testing.T) {
	tests := []struct {
		name        string
		primaries   int
		replicas    int
		nodes       func() map[int]Node
		wantActions []Action
		wantBlocked string // substring; empty when not blocked
		canonical   bool
	}{
		{
			name: "canonical layout", primaries: 3, replicas: 1,
			nodes:     canonicalP3R1,
			canonical: true,
		},
		{
			name: "canonical layout with a migration in progress is left alone", primaries: 3, replicas: 1,
			nodes: func() map[int]Node {
				n := canonicalP3R1()
				n[0] = primary("n0", "0-5460 [5461->-n1]")
				return n
			},
			canonical: true,
		},
		{
			name: "no replicas", primaries: 3, replicas: 0,
			nodes: func() map[int]Node {
				n := canonicalP3R1()
				delete(n, 3)
				delete(n, 4)
				delete(n, 5)
				return n
			},
			canonical: true,
		},
		{
			name: "primary swapped with its replica", primaries: 3, replicas: 1,
			nodes: func() map[int]Node {
				n := canonicalP3R1()
				n[0] = replica("n0", "n3")
				n[3] = primary("n3", "0-5460")
				return n
			},
			wantActions: []Action{failover(0)},
		},
		{
			name: "second replica promoted with two replicas per primary", primaries: 2, replicas: 2,
			nodes: func() map[int]Node {
				return map[int]Node{
					0: replica("n0", "n3"),
					1: primary("n1", "8192-16383"),
					2: replica("n2", "n3"),
					3: primary("n3", "0-8191"),
					4: replica("n4", "n1"),
					5: replica("n5", "n1"),
				}
			},
			wantActions: []Action{failover(0)},
		},
		{
			name: "two shards swapped", primaries: 3, replicas: 1,
			nodes: func() map[int]Node {
				n := canonicalP3R1()
				n[0], n[3] = replica("n0", "n3"), primary("n3", "0-5460")
				n[2], n[5] = replica("n2", "n5"), primary("n5", "10923-16383")
				return n
			},
			wantActions: []Action{failover(0), failover(2)},
		},
		{
			name: "primary ordinal replicating another primary ordinal is moved first", primaries: 3, replicas: 1,
			nodes: func() map[int]Node {
				n := canonicalP3R1()
				n[0] = replica("n0", "n1")
				n[3] = primary("n3", "0-5460")
				return n
			},
			wantActions: []Action{replicate(0, "n3")},
		},
		{
			name: "empty primary on a primary ordinal is attached to the shard it will take over", primaries: 3, replicas: 1,
			nodes: func() map[int]Node {
				n := canonicalP3R1()
				n[0] = primary("n0", "")
				n[3] = primary("n3", "0-5460")
				return n
			},
			wantActions: []Action{replicate(0, "n3")},
		},
		{
			name: "two primary ordinals replicating the same primary", primaries: 2, replicas: 1,
			nodes: func() map[int]Node {
				return map[int]Node{
					0: replica("n0", "n2"),
					1: replica("n1", "n2"),
					2: primary("n2", "0-8191"),
					3: primary("n3", "8192-16383"),
				}
			},
			wantActions: []Action{failover(0), replicate(1, "n3")},
		},
		{
			name: "replica ordinals attached to the wrong primary", primaries: 3, replicas: 1,
			nodes: func() map[int]Node {
				n := canonicalP3R1()
				n[3] = replica("n3", "n1")
				n[4] = replica("n4", "n0")
				return n
			},
			wantActions: []Action{replicate(3, "n0"), replicate(4, "n1")},
		},
		{
			name: "empty primary on a replica ordinal", primaries: 3, replicas: 1,
			nodes: func() map[int]Node {
				n := canonicalP3R1()
				n[5] = primary("n5", "")
				return n
			},
			wantActions: []Action{replicate(5, "n2")},
		},
		{
			name: "stale migrating marker on an empty node does not block", primaries: 3, replicas: 1,
			nodes: func() map[int]Node {
				n := canonicalP3R1()
				n[0], n[3] = replica("n0", "n3"), primary("n3", "0-5460")
				n[5] = primary("n5", "[10923->-n2]")
				return n
			},
			wantActions: []Action{failover(0)},
		},
		{
			name: "slot being imported", primaries: 3, replicas: 1,
			nodes: func() map[int]Node {
				n := canonicalP3R1()
				n[0], n[3] = replica("n0", "n3"), primary("n3", "0-5460")
				n[5] = primary("n5", "[10923-<-n2]")
				return n
			},
			wantBlocked: "migration in progress",
		},
		{
			name: "unreachable ordinal", primaries: 3, replicas: 1,
			nodes: func() map[int]Node {
				n := canonicalP3R1()
				delete(n, 4)
				return n
			},
			wantBlocked: "ordinal 4 is not reachable",
		},
		{
			name: "migration in progress", primaries: 3, replicas: 1,
			nodes: func() map[int]Node {
				n := canonicalP3R1()
				n[0] = replica("n0", "n3")
				n[3] = primary("n3", "0-5460 [5460->-n1]")
				return n
			},
			wantBlocked: "migration in progress",
		},
		{
			name: "shard served outside the ordinals", primaries: 3, replicas: 1,
			nodes: func() map[int]Node {
				n := canonicalP3R1()
				n[0] = replica("n0", "ghost")
				n[3] = replica("n3", "ghost")
				return n
			},
			wantBlocked: "2 of ordinals 0..5 are primaries serving slots, want 3",
		},
		{
			name: "more primaries serving slots than expected", primaries: 3, replicas: 1,
			nodes: func() map[int]Node {
				n := canonicalP3R1()
				n[0] = primary("n0", "0-2000")
				n[3] = primary("n3", "2001-5460")
				return n
			},
			wantBlocked: "4 of ordinals 0..5 are primaries serving slots, want 3",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan := PlanCanonical(tt.nodes(), tt.primaries, tt.replicas)
			if plan.Canonical != tt.canonical {
				t.Fatalf("Canonical = %v, want %v (plan %+v)", plan.Canonical, tt.canonical, plan)
			}
			if tt.wantBlocked == "" && plan.Blocked != "" {
				t.Fatalf("unexpected Blocked %q", plan.Blocked)
			}
			if tt.wantBlocked != "" {
				if !strings.Contains(plan.Blocked, tt.wantBlocked) {
					t.Fatalf("Blocked = %q, want it to contain %q", plan.Blocked, tt.wantBlocked)
				}
				if len(plan.Actions) != 0 {
					t.Fatalf("a blocked plan must have no actions, got %+v", plan.Actions)
				}
			}
			got := make([]Action, 0, len(plan.Actions))
			for _, a := range plan.Actions {
				got = append(got, Action{Kind: a.Kind, Ordinal: a.Ordinal, TargetID: a.TargetID})
			}
			want := tt.wantActions
			if want == nil {
				want = []Action{}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("Actions = %+v, want %+v", got, want)
			}
		})
	}
}

// TestPlanCanonical_ConvergesWithoutTouchingSlotOwners applies each plan to an in-memory model of
// Redis and checks that the cross-shard case converges and never replicates a slot owner.
func TestPlanCanonical_ConvergesWithoutTouchingSlotOwners(t *testing.T) {
	nodes := map[int]Node{
		0: replica("n0", "n1"),
		1: primary("n1", "5461-10922"),
		2: primary("n2", "10923-16383"),
		3: primary("n3", "0-5460"),
		4: replica("n4", "n3"),
		5: replica("n5", "n2"),
	}
	byID := func(id string) int {
		for o, n := range nodes {
			if n.ID == id {
				return o
			}
		}
		t.Fatalf("unknown node %s", id)
		return -1
	}

	for range 5 {
		plan := PlanCanonical(nodes, 3, 1)
		if plan.Blocked != "" {
			t.Fatalf("unexpected Blocked %q", plan.Blocked)
		}
		if plan.Canonical {
			return
		}
		for _, a := range plan.Actions {
			n := nodes[a.Ordinal]
			switch a.Kind {
			case ActionReplicate:
				if n.HoldsSlots() {
					t.Fatalf("replicate on slot owner ordinal %d", a.Ordinal)
				}
				nodes[a.Ordinal] = replica(n.ID, a.TargetID)
			case ActionFailover:
				old := byID(n.MasterID)
				nodes[a.Ordinal] = primary(n.ID, nodes[old].Slots)
				for o, m := range nodes {
					if m.MasterID == nodes[old].ID {
						nodes[o] = replica(m.ID, n.ID)
					}
				}
				nodes[old] = replica(nodes[old].ID, n.ID)
			}
		}
	}
	t.Fatalf("layout did not converge: %+v", nodes)
}

func TestReclaimAction(t *testing.T) {
	owner := primary("n3", "0-5460")
	tests := []struct {
		name string
		node Node
		own  []Node
		want *Action
	}{
		{
			name: "replica of its own replica ordinal",
			node: replica("n0", "n3"), own: []Node{owner},
			want: &Action{Kind: ActionFailover, Ordinal: 0},
		},
		{
			name: "empty primary whose own replica ordinal serves its shard",
			node: primary("n0", ""), own: []Node{owner},
			want: &Action{Kind: ActionReplicate, Ordinal: 0, TargetID: "n3"},
		},
		{
			name: "second replica ordinal serves the shard",
			node: replica("n0", "n2"), own: []Node{replica("n2", "n3"), owner},
			want: &Action{Kind: ActionReplicate, Ordinal: 0, TargetID: "n3"},
		},
		{name: "drained node replicating the reshard destination", node: replica("n1", "n2"), own: []Node{replica("n4", "n1")}},
		{name: "drained node with a stale migrating marker", node: primary("n1", "[5461->-n2]"), own: []Node{replica("n4", "n1")}},
		{name: "node serving slots", node: primary("n0", "0-100"), own: []Node{owner}},
		{name: "node importing a slot", node: primary("n0", "[5-<-n9]"), own: []Node{owner}},
		{name: "own replica ordinal is an empty primary", node: replica("n0", "n3"), own: []Node{primary("n3", "")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := ReclaimAction(0, tt.node, tt.own)
			if tt.want == nil {
				if ok {
					t.Fatalf("unexpected action %+v", got)
				}
				return
			}
			got.Reason = ""
			if !ok || got != *tt.want {
				t.Fatalf("ReclaimAction = %+v, %v; want %+v", got, ok, *tt.want)
			}
		})
	}
}

func TestFromSelfAndHoldsSlots(t *testing.T) {
	r := FromSelf(redis.ClusterNode{ID: "a", Flags: "myself,slave", Primary: "b"})
	if r.Master || r.MasterID != "b" || r.HoldsSlots() {
		t.Fatalf("replica parsed as %+v", r)
	}
	p := FromSelf(redis.ClusterNode{ID: "b", Flags: "myself,master", Primary: "-", Slots: "0-100"})
	if !p.Master || p.MasterID != "" || !p.HoldsSlots() {
		t.Fatalf("primary parsed as %+v", p)
	}
	if !(Node{Master: true, Slots: "[5-<-c]"}).HoldsSlots() {
		t.Fatal("a node importing a slot must count as holding slots")
	}
	if (Node{Master: true, Slots: "[5->-c]"}).HoldsSlots() {
		t.Fatal("a stale migrating marker on a node without slots must not count as holding slots")
	}
}
