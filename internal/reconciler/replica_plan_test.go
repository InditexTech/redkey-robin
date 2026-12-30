// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"fmt"
	"testing"

	"github.com/inditextech/redkey-robin/internal/redis"
)

func primaryNode(name string) *redis.Node {
	return &redis.Node{Name: name, ID: "id-" + name, Flags: "master"}
}

// replicaNode is a replica of the primary with the given name; "" is a node that is not a replica yet.
func replicaNode(name, of string) *redis.Node {
	if of == "" {
		return &redis.Node{Name: name, ID: "id-" + name, Flags: "master", PrimaryID: "-"}
	}
	return &redis.Node{Name: name, ID: "id-" + name, Flags: "slave", PrimaryID: "id-" + of}
}

func assignmentNames(a []replicaAssignment) map[string]string {
	out := map[string]string{}
	for _, x := range a {
		out[x.replica.Name] = x.primary.Name
	}
	return out
}

func TestPlanReplicaAssignments(t *testing.T) {
	cases := []struct {
		name      string
		primaries []*redis.Node
		replicas  []*redis.Node
		r         int
		want      map[string]string
	}{
		{
			name:      "a new cluster fills the primaries in order",
			primaries: []*redis.Node{primaryNode("p0"), primaryNode("p1"), primaryNode("p2")},
			replicas: []*redis.Node{replicaNode("r3", ""), replicaNode("r4", ""), replicaNode("r5", ""),
				replicaNode("r6", ""), replicaNode("r7", ""), replicaNode("r8", "")},
			r:    2,
			want: map[string]string{"r3": "p0", "r4": "p0", "r5": "p1", "r6": "p1", "r7": "p2", "r8": "p2"},
		},
		{
			name:      "one replica to two keeps the existing ones where they are",
			primaries: []*redis.Node{primaryNode("p0"), primaryNode("p1"), primaryNode("p2")},
			replicas: []*redis.Node{replicaNode("r3", "p0"), replicaNode("r4", "p1"), replicaNode("r5", "p2"),
				replicaNode("r6", ""), replicaNode("r7", ""), replicaNode("r8", "")},
			r:    2,
			want: map[string]string{"r3": "p0", "r4": "p1", "r5": "p2", "r6": "p0", "r7": "p1", "r8": "p2"},
		},
		{
			name:      "roles shuffled by a failover: the promoted replica is a primary and its old primary a replica",
			primaries: []*redis.Node{primaryNode("p1"), primaryNode("p2"), primaryNode("r3")},
			replicas: []*redis.Node{replicaNode("p0", "r3"), replicaNode("r4", "p1"), replicaNode("r5", "p2"),
				replicaNode("r6", ""), replicaNode("r7", ""), replicaNode("r8", "")},
			r:    2,
			want: map[string]string{"p0": "r3", "r4": "p1", "r5": "p2", "r6": "p1", "r7": "p2", "r8": "r3"},
		},
		{
			name:      "a primary replaced by an empty node: its replicas are not moved to it",
			primaries: []*redis.Node{primaryNode("p1"), primaryNode("p2"), primaryNode("r3")},
			replicas: []*redis.Node{replicaNode("p0new", ""), replicaNode("r4", "p1"), replicaNode("r5", "p2"),
				replicaNode("r6", ""), replicaNode("r7", ""), replicaNode("r8", "")},
			r:    2,
			want: map[string]string{"r4": "p1", "r5": "p2", "p0new": "p1", "r6": "p2", "r7": "r3", "r8": "r3"},
		},
		{
			name:      "a replica of a node that is not a primary any more is placed on a primary with room",
			primaries: []*redis.Node{primaryNode("p0"), primaryNode("p1")},
			replicas:  []*redis.Node{replicaNode("r2", "p0"), replicaNode("r3", "gone")},
			r:         1,
			want:      map[string]string{"r2": "p0", "r3": "p1"},
		},
		{
			name:      "a primary with more replicas than wanted keeps them when no primary has room",
			primaries: []*redis.Node{primaryNode("p0"), primaryNode("p1")},
			replicas:  []*redis.Node{replicaNode("r2", "p0"), replicaNode("r3", "p0"), replicaNode("r4", "p1")},
			r:         1,
			want:      map[string]string{"r2": "p0", "r3": "p0", "r4": "p1"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := assignmentNames(planReplicaAssignments(tc.primaries, tc.replicas, tc.r, nil))
			if fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Fatalf("assignments = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestPlanReplicaAssignmentsNeverMovesAReplicaThatHasRoom(t *testing.T) {
	// Whatever the order of the replicas, one that follows a primary with room keeps it.
	primaries := []*redis.Node{primaryNode("p0"), primaryNode("p1"), primaryNode("p2")}
	replicas := []*redis.Node{replicaNode("r5", "p2"), replicaNode("n1", ""), replicaNode("r3", "p0"),
		replicaNode("n2", ""), replicaNode("r4", "p1"), replicaNode("n3", "")}
	got := assignmentNames(planReplicaAssignments(primaries, replicas, 2, nil))
	for replica, want := range map[string]string{"r3": "p0", "r4": "p1", "r5": "p2"} {
		if got[replica] != want {
			t.Fatalf("%s moved to %s, want it to stay on %s", replica, got[replica], want)
		}
	}
}

func TestPlanReplicaAssignmentsWithoutPrimaries(t *testing.T) {
	if got := planReplicaAssignments(nil, []*redis.Node{replicaNode("r", "")}, 1, nil); got != nil {
		t.Fatalf("expected no assignments, got %v", got)
	}
	if got := planReplicaAssignments([]*redis.Node{primaryNode("p")}, []*redis.Node{replicaNode("r", "")}, 0, nil); got != nil {
		t.Fatalf("expected no assignments without replicas per primary, got %v", got)
	}
}
