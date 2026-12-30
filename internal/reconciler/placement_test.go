// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// onNodes places a pod named after each entry at the IP of its address.
func onNodes(pods map[string]string) placements {
	p := placements{}
	for addr, node := range pods {
		p[extractIP(addr)] = kubernetes.PodPlacement{Pod: "pod-" + extractIP(addr), Node: node}
	}
	return p
}

func at(n *redis.Node, ip string) *redis.Node {
	n.Addr = ip + ":6379"
	return n
}

func TestPlanReplicaAssignmentsPrefersAnotherNode(t *testing.T) {
	nodes := onNodes(map[string]string{
		"p0": "a", "p1": "b", "p2": "c",
		"r0": "a", "r1": "b", "r2": "c",
	})
	for _, tc := range []struct {
		name     string
		replicas []*redis.Node
		nodes    placements
		shared   int
	}{
		// Taking the first primary on another node for each in turn leaves r2 only the primary of its node.
		{name: "one per node", replicas: []*redis.Node{
			at(replicaNode("r0", ""), "r0"), at(replicaNode("r1", ""), "r1"), at(replicaNode("r2", ""), "r2"),
		}, nodes: nodes},
		{name: "too few nodes", replicas: []*redis.Node{
			at(replicaNode("r0", ""), "r0"), at(replicaNode("r1", ""), "r1"), at(replicaNode("r2", ""), "r2"),
		}, nodes: onNodes(map[string]string{"p0": "a", "p1": "a", "p2": "a", "r0": "a", "r1": "b", "r2": "a"}), shared: 2},
		{name: "an attached replica is not moved", replicas: []*redis.Node{
			at(replicaNode("r0", "p0"), "r0"), at(replicaNode("r1", ""), "r1"), at(replicaNode("r2", ""), "r2"),
		}, nodes: nodes, shared: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primaries := []*redis.Node{at(primaryNode("p0"), "p0"), at(primaryNode("p1"), "p1"), at(primaryNode("p2"), "p2")}
			shared, used := 0, map[string]bool{}
			for _, a := range planReplicaAssignments(primaries, tc.replicas, 1, tc.nodes) {
				used[a.primary.Name] = true
				if tc.nodes[extractIP(a.replica.Addr)].Node == tc.nodes[extractIP(a.primary.Addr)].Node {
					shared++
				}
				if a.replica.IsReplica() && a.replica.PrimaryID != a.primary.ID {
					t.Errorf("%s was moved to %s", a.replica.Name, a.primary.Name)
				}
			}
			if shared != tc.shared || len(used) != 3 {
				t.Errorf("got %d replicas on the node of their primary and %d primaries with a replica, want %d and 3",
					shared, len(used), tc.shared)
			}
		})
	}
}

// The copy goes before the node: among the followers of a primary with one too many, the synced one stays even if it
// is on the node of the primary, and between two synced ones the one on another node stays.
func TestSyncedFollowersFirstPrefersTheCopyThenTheNode(t *testing.T) {
	nodes := onNodes(map[string]string{"p": "a", "same": "a", "other": "b"})
	cr := &ClusterReconciler{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	follower := func(ip, info string) *redis.Node {
		s := startFollower(t, ip, "id-p", info)
		n := redis.NewNode(ip, s.addr(), "")
		t.Cleanup(func() { _ = n.Close() })
		n.ID, n.Flags, n.PrimaryID = "id-"+ip, "slave", "id-p"
		return at(n, ip)
	}
	for _, tc := range []struct {
		name, same, other, want string
	}{
		{name: "only the one on the node of the primary is synced", same: linkedInfo, other: loadingInfo, want: "same"},
		{name: "both synced", same: linkedInfo, other: linkedInfo, want: "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := cr.syncedFollowersFirst(context.Background(), []*redis.Node{at(primaryNode("p"), "p")},
				[]*redis.Node{follower("same", tc.same), follower("other", tc.other)}, 1, nodes)
			if got[0].Name != tc.want {
				t.Errorf("got %s first, want %s", got[0].Name, tc.want)
			}
		})
	}
}

func TestReplicaSpreadGivesUpTheReplicaOnTheNodeOfItsPrimary(t *testing.T) {
	stubs := map[string]*stubNode{
		"10.0.0.1:6379": startFollower(t, "other", "crowded", linkedInfo),
		"10.0.0.2:6379": startFollower(t, "same", "crowded", linkedInfo),
	}
	hr := NewHealthReconciler(nil, func(addr, password string) *redis.Client {
		return redis.NewClient(stubs[addr].addr(), password)
	}, config.NewRuntimeConfig(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	hr.placements = func(context.Context) placements {
		return onNodes(map[string]string{"10.0.0.1": "b", "10.0.0.2": "a", "10.0.0.3": "a", "10.0.0.4": "c"})
	}
	report := &health.Report{ClusterNodes: []redis.ClusterNode{
		{ID: "crowded", IP: "10.0.0.3", Flags: "master"},
		{ID: "short", IP: "10.0.0.4", Flags: "master"},
		{ID: "other", IP: "10.0.0.1", Flags: "slave", Primary: "crowded"},
		{ID: "same", IP: "10.0.0.2", Flags: "slave", Primary: "crowded"},
	}}

	// The stub refuses the CONFIG SET that goes before the CLUSTER REPLICATE: who gets it is who was chosen.
	_, _ = hr.remediateReplicaSpread(context.Background(), report, nil, "", 2, 1)

	other, same := stubs["10.0.0.1:6379"], stubs["10.0.0.2:6379"]
	if other.received("CONFIG SET") || !same.received("CONFIG SET") {
		t.Fatalf("the replica on the node of the primary must move: other=%v, same=%v",
			other.received("CONFIG SET"), same.received("CONFIG SET"))
	}
}

func TestPlacementProblems(t *testing.T) {
	master := func(id, ip string) redis.ClusterNode {
		return redis.ClusterNode{ID: id, IP: ip, Flags: "master", Slots: "0-5460"}
	}
	replica := func(of, ip string) redis.ClusterNode {
		return redis.ClusterNode{ID: "r" + ip, IP: ip, Flags: "slave,nofailover", Primary: of}
	}
	cluster := []redis.ClusterNode{
		master("a", "1"), master("b", "2"), master("c", "3"), {ID: "empty", IP: "7", Flags: "master", Slots: "[1->-x]"},
		replica("a", "4"), replica("b", "5"), replica("c", "6"), replica("c", "8"),
	}
	for _, tc := range []struct {
		name  string
		nodes map[string]string
		want  []string
	}{
		{name: "spread", nodes: map[string]string{"1": "a", "2": "b", "3": "c", "4": "b", "5": "c", "6": "c", "7": "a", "8": "a"}},
		{name: "a shard on one node and two primaries on another",
			nodes: map[string]string{"1": "a", "2": "b", "3": "b", "4": "a", "5": "c", "6": "c", "8": "a"},
			want: []string{
				"every copy of the shard of pod-1 is on node a (pod-1, pod-4)",
				"node b holds 2 of the 3 primaries",
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := placements{}
			for ip, node := range tc.nodes {
				p[ip] = kubernetes.PodPlacement{Pod: "pod-" + ip, Node: node}
			}
			got := p.placementProblems(cluster)
			if len(got) != len(tc.want) || !slices.EqualFunc(got, tc.want, strings.HasPrefix) {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestSetPlacementCondition(t *testing.T) {
	cfg := &redisv1.RedkeyConfig{Spec: redisv1.RedkeyConfigSpec{Primaries: 3, ReplicasPerPrimary: 1}}
	nodes := make([]redis.ClusterNode, 0, 4)
	nodes = append(nodes, redis.ClusterNode{ID: "a", IP: "1", Flags: "master", Slots: "0-16383"},
		redis.ClusterNode{ID: "b", IP: "2", Flags: "slave", Primary: "a"})
	on := func(primary, replica string) placements {
		return placements{"1": {Pod: "pod-1", Node: primary}, "2": {Pod: "pod-2", Node: replica}}
	}
	condition := func() *metav1.Condition {
		return meta.FindStatusCondition(cfg.Status.Conditions, conditionNodePlacement)
	}
	// A shard with its copies on one node, and the only primary, are two problems.
	if msg := setPlacementCondition(cfg, nodes, on("x", "x")); msg == "" || condition().Status != metav1.ConditionFalse {
		t.Errorf("a new problem must be returned to be logged: %q, %+v", msg, condition())
	}
	if msg := setPlacementCondition(cfg, nodes, on("x", "x")); msg != "" {
		t.Errorf("the same problem must not be logged again: %s", msg)
	}
	three := append(nodes, redis.ClusterNode{ID: "c", IP: "3", Flags: "master", Slots: "1"},
		redis.ClusterNode{ID: "d", IP: "4", Flags: "master", Slots: "2"})
	spread := on("x", "y")
	spread["3"], spread["4"] = kubernetes.PodPlacement{Node: "y"}, kubernetes.PodPlacement{Node: "z"}
	if msg := setPlacementCondition(cfg, three, spread); msg != "" || condition().Status != metav1.ConditionTrue {
		t.Errorf("got %q, %+v", msg, condition())
	}
	cfg.Spec.ReplicasPerPrimary = 0
	setPlacementCondition(cfg, nodes, on("x", "x"))
	if condition() != nil {
		t.Error("a cluster without replicas has no placement condition")
	}
}
