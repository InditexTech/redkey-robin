// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/inditextech/redkey-robin/internal/redis"
)

// scaleDownLayout builds nodes from "ordinal:role" specs: "0:M" is a primary owning slots, "6:E" an
// empty primary and "3:R0" a replica of the node at ordinal 0.
func scaleDownLayout(specs ...string) []*redis.Node {
	nodes := make([]*redis.Node, 0, len(specs))
	byOrd := map[string]*redis.Node{}
	for _, spec := range specs {
		ord, role, _ := strings.Cut(spec, ":")
		n := &redis.Node{Name: "c-" + ord, ID: "id-" + ord, PrimaryID: "-"}
		switch role {
		case "M":
			n.Flags, n.Slots = "master", "0-100"
		case "E":
			n.Flags = "master"
		default:
			n.Flags, n.PrimaryID = "slave", "id-"+strings.TrimPrefix(role, "R")
		}
		nodes = append(nodes, n)
		byOrd[ord] = n
	}
	return nodes
}

func testOrdinalOf(name string) int {
	_, s, _ := strings.Cut(name, "-")
	o, _ := strconv.Atoi(s)
	return o
}

func names(nodes []*redis.Node) []string {
	out := make([]string, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, n.Name)
	}
	return out
}

func TestPlanScaleDown(t *testing.T) {
	cases := []struct {
		name                          string
		nodes                         []*redis.Node
		primaries, r, total           int
		keep, drain, failover, remove []string
		replicas                      []string
		attach                        []string // "node>primary"
		wantErr                       bool
	}{
		{
			name:      "canonical 3P/1R to 2P/1R",
			r:         1,
			nodes:     scaleDownLayout("0:M", "1:M", "2:M", "3:R0", "4:R1", "5:R2"),
			primaries: 2, total: 4,
			keep: []string{"c-0", "c-1"}, drain: []string{"c-2"}, replicas: []string{"c-2", "c-3"},
			remove: []string{"c-4", "c-5"},
		},
		{
			name:      "primaries on removed ordinals are failed over to surviving replicas first",
			r:         1,
			nodes:     scaleDownLayout("0:M", "1:R4", "2:R5", "3:R0", "4:M", "5:M"),
			primaries: 2, total: 4,
			keep: []string{"c-0"}, drain: []string{"c-5"}, failover: []string{"c-1"},
			replicas: []string{"c-2", "c-3"}, remove: []string{"c-4"},
		},
		{
			name:      "after the failover, the shard on the removed ordinal is drained",
			r:         1,
			nodes:     scaleDownLayout("0:M", "1:M", "2:R5", "3:R0", "4:R1", "5:M"),
			primaries: 2, total: 4,
			keep: []string{"c-0", "c-1"}, drain: []string{"c-5"}, replicas: []string{"c-2", "c-3"},
			remove: []string{"c-4"},
		},
		{
			name:      "replicas only: 3P/2R to 3P/1R with a primary on a removed ordinal",
			r:         1,
			nodes:     scaleDownLayout("0:M", "1:M", "2:R8", "3:R0", "4:R0", "5:R1", "6:R1", "7:R8", "8:M"),
			primaries: 3, total: 6,
			keep: []string{"c-0", "c-1"}, failover: []string{"c-2"},
			replicas: []string{"c-3", "c-4", "c-5"}, remove: []string{"c-6", "c-7", "c-8"},
		},
		{
			name:      "an empty primary that survives becomes a replica",
			r:         1,
			nodes:     scaleDownLayout("0:M", "1:M", "2:E", "3:R0", "4:R1"),
			primaries: 2, total: 4,
			keep: []string{"c-0", "c-1"}, replicas: []string{"c-2", "c-3"}, remove: []string{"c-4"},
		},
		{
			name:      "a kept shard without any surviving pod cannot be kept",
			r:         1,
			nodes:     scaleDownLayout("0:M", "1:R0", "2:M", "3:R2"),
			primaries: 2, total: 2,
			wantErr: true,
		},
		{
			// Without replicas, a pod of a surviving ordinal that owns no slots (for example one that came
			// back empty after its pod was lost) is the only way to reach the target: the slots of the
			// removed ordinals move onto it (Robin#116).
			name:      "a surviving primary without slots is kept when too few survivors own slots",
			r:         0,
			nodes:     scaleDownLayout("0:M", "1:M", "2:E", "3:M", "4:M", "5:M", "6:M", "7:M", "8:M", "9:M"),
			primaries: 3, total: 3,
			keep:  []string{"c-0", "c-1", "c-2"},
			drain: []string{"c-3", "c-4", "c-5", "c-6", "c-7", "c-8", "c-9"},
		},
		{
			name:      "several surviving primaries without slots are kept, lowest ordinals first",
			r:         0,
			nodes:     scaleDownLayout("0:E", "1:M", "2:E", "3:M", "4:M"),
			primaries: 3, total: 3,
			keep:  []string{"c-0", "c-1", "c-2"},
			drain: []string{"c-3", "c-4"},
		},
		{
			name:      "a shard that a surviving replica can keep is preferred to a primary without slots",
			r:         1,
			nodes:     scaleDownLayout("0:M", "1:E", "2:R3", "3:M", "4:R0"),
			primaries: 2, total: 3,
			keep: []string{"c-0"}, failover: []string{"c-2"},
			replicas: []string{"c-1"}, remove: []string{"c-3", "c-4"},
		},
		{
			// Run 50189930533 (redkey-robin#148): 3P/2R to 3P/1R, the primary of a shard and both its replicas are on
			// removed ordinals, and a surviving pod came back empty. It takes the shard by replication; no slot moves.
			name:      "replicas only: a shard with no surviving pod is handed to a surviving empty primary",
			nodes:     scaleDownLayout("0:M", "1:M", "2:E", "3:R0", "4:R1", "5:R0", "6:R7", "7:M", "8:R7"),
			primaries: 3, r: 1, total: 6,
			keep: []string{"c-0", "c-1"}, attach: []string{"c-2>c-7"},
			replicas: []string{"c-3", "c-4", "c-5"}, remove: []string{"c-6", "c-7", "c-8"},
		},
		{
			// Run 50646392891 (redkey-robin#195): the same change, and no surviving pod came back empty, so nothing
			// can take the shard of pod 8. A shard that keeps more pods than it needs gives one of its replicas, the
			// highest ordinal of those, by replication.
			name:      "replicas only: a shard with no surviving pod is handed to a surplus replica when no primary is empty",
			nodes:     scaleDownLayout("0:M", "1:M", "2:R1", "3:R0", "4:R0", "5:R1", "6:R8", "7:R8", "8:M"),
			primaries: 3, r: 1, total: 6,
			keep: []string{"c-0", "c-1"}, attach: []string{"c-5>c-8"},
			replicas: []string{"c-2", "c-3", "c-4"}, remove: []string{"c-6", "c-7", "c-8"},
		},
		{
			// An empty primary is the first choice: it holds nothing that a shard needs.
			name:      "replicas only: an empty primary is preferred to a surplus replica",
			nodes:     scaleDownLayout("0:M", "1:M", "2:E", "3:R0", "4:R0", "5:R1", "6:R8", "7:R8", "8:M"),
			primaries: 3, r: 1, total: 6,
			keep: []string{"c-0", "c-1"}, attach: []string{"c-2>c-8"},
			replicas: []string{"c-3", "c-4", "c-5"}, remove: []string{"c-6", "c-7", "c-8"},
		},
		{
			// Once attached, the empty pod is a surviving replica of the shard: the next pass fails it over.
			name:      "replicas only: the attached pod is then promoted",
			nodes:     scaleDownLayout("0:M", "1:M", "2:R7", "3:R0", "4:R1", "5:R0", "6:R7", "7:M", "8:R7"),
			primaries: 3, r: 1, total: 6,
			keep: []string{"c-0", "c-1"}, failover: []string{"c-2"},
			replicas: []string{"c-3", "c-4", "c-5"}, remove: []string{"c-6", "c-7", "c-8"},
		},
		{
			// Fewer primaries: the shards past the target are still drained, onto the kept ones.
			name:      "a scale-down of primaries attaches the kept shard and drains the dropped one",
			nodes:     scaleDownLayout("0:M", "1:E", "2:R0", "3:R0", "4:R5", "5:M", "6:M", "7:R6"),
			primaries: 2, r: 1, total: 4,
			keep: []string{"c-0"}, attach: []string{"c-1>c-5"}, drain: []string{"c-6"},
			replicas: []string{"c-2", "c-3"}, remove: []string{"c-4", "c-5", "c-7"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := planScaleDown(tc.nodes, tc.primaries, tc.r, tc.total, testOrdinalOf)
			if (p.err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", p.err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			check := func(what string, got []*redis.Node, want []string) {
				t.Helper()
				g := names(got)
				slices.Sort(g)
				if want == nil {
					want = []string{}
				}
				if fmt.Sprint(g) != fmt.Sprint(want) {
					t.Errorf("%s = %v, want %v", what, g, want)
				}
			}
			check("keepPrimaries", p.keepPrimaries, tc.keep)
			check("drainPrimaries", p.drainPrimaries, tc.drain)
			check("failovers", p.failovers, tc.failover)
			check("keepReplicas", p.keepReplicas, tc.replicas)
			check("removeReplicas", p.removeReplicas, tc.remove)
			attaches := make([]string, 0, len(p.attaches))
			for _, a := range p.attaches {
				attaches = append(attaches, a.node.Name+">"+a.owner.Name)
			}
			if want := tc.attach; fmt.Sprint(attaches) != fmt.Sprint(append([]string{}, want...)) {
				t.Errorf("attaches = %v, want %v", attaches, want)
			}
		})
	}
}

func TestOrderReplicasForPrimariesKeepsExistingAssignments(t *testing.T) {
	nodes := scaleDownLayout("0:M", "1:M", "2:M", "3:R0", "4:R0", "5:R1", "6:E")
	primaries := []*redis.Node{nodes[0], nodes[1], nodes[2]}
	replicas := []*redis.Node{nodes[3], nodes[4], nodes[5], nodes[6]}
	got := names(orderReplicasForPrimaries(primaries, replicas, 1))
	// Primary 0 keeps 3, primary 1 keeps 5, primary 2 gets the first unassigned replica (4).
	if want := []string{"c-3", "c-5", "c-4", "c-6"}; !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

// surplusReplicas gives the replicas that a kept shard has beyond what it ends with, and never the one that a shard whose
// primary is on a removed ordinal is failed over to.
func TestSurplusReplicas(t *testing.T) {
	// The ordinals below 8 survive. Shard 0 has its primary and 3 replicas on surviving ordinals; shard 8 has its
	// primary on a removed ordinal and 3 replicas that survive, the first of which takes it over; shard 10 has nothing
	// that survives.
	nodes := scaleDownLayout("0:M", "1:R0", "2:R0", "3:R0", "8:M", "4:R8", "5:R8", "6:R8", "10:M", "11:R10", "12:R10")
	var shards []*scaleDownShard
	byID := map[string]*scaleDownShard{}
	for _, n := range nodes {
		if n.IsPrimary() {
			sh := &scaleDownShard{owner: n}
			shards = append(shards, sh)
			byID[n.ID] = sh
		}
	}
	for _, n := range nodes {
		if sh, ok := byID[n.PrimaryID]; ok && n.IsReplica() {
			sh.replicas = append(sh.replicas, n)
		}
	}
	survives := func(n *redis.Node) bool { return testOrdinalOf(n.Name) < 8 }
	for _, sh := range shards {
		switch {
		case survives(sh.owner):
			sh.class = 0
		case slices.ContainsFunc(sh.replicas, survives):
			sh.class = 1
		default:
			sh.class = 2
		}
	}

	// With 1 replica per primary each shard ends with 2 pods: shard 0 has 4 and gives 2, shard 8 has 3 survivors and
	// gives 1, not the first of them (c-4), which it fails over to.
	got := names(surplusReplicas(shards, 1, survives, testOrdinalOf))
	if want := []string{"c-6", "c-3", "c-2"}; !slices.Equal(got, want) {
		t.Errorf("surplus with 1 replica = %v, want %v (highest ordinals first)", got, want)
	}
	// With 2 replicas each ends with 3: shard 0 gives 1, shard 8 gives none.
	got = names(surplusReplicas(shards, 2, survives, testOrdinalOf))
	if want := []string{"c-3"}; !slices.Equal(got, want) {
		t.Errorf("surplus with 2 replicas = %v, want %v", got, want)
	}
}
