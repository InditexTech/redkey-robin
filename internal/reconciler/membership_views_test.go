// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"testing"

	"github.com/inditextech/redkey-robin/internal/redis"
)

func entry(id, addr, flags, primary, slots string) redis.ClusterNode {
	return redis.ClusterNode{ID: id, Addr: addr, IP: extractIP(addr), Flags: flags, Primary: primary, Slots: slots}
}

func ids(nodes []redis.ClusterNode) []string {
	out := make([]string, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, n.ID)
	}
	return out
}

func TestIsNoaddrSlotOwner(t *testing.T) {
	tests := []struct {
		name string
		cn   redis.ClusterNode
		want bool
	}{
		{"noaddr with slots", redis.ClusterNode{Flags: "master,noaddr", Slots: "0-5460"}, true},
		{"noaddr without slots", redis.ClusterNode{Flags: "master,noaddr"}, false},
		{"slots with an address", redis.ClusterNode{IP: "10.0.0.1", Flags: "master", Slots: "0-5460"}, false},
		{"failing with an address", redis.ClusterNode{IP: "10.0.0.1", Flags: "master,fail", Slots: "0-5460"}, false},
	}
	for _, tc := range tests {
		if got := isNoaddrSlotOwner(tc.cn); got != tc.want {
			t.Errorf("%s: isNoaddrSlotOwner = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestMergeViewsFindsTheGhostTheSeedDoesNotKnow(t *testing.T) {
	live := map[string]struct{}{"10.0.0.1": {}, "10.0.0.2": {}, "10.0.0.3": {}}
	// The seed is a node restarted under a new ID: it knows itself and a replica without its primary.
	seed := []redis.ClusterNode{
		entry("new", "10.0.0.1:6379@16379", "myself,master", "-", ""),
		entry("replica", "10.0.0.3:6379@16379", "slave", "-", ""),
	}
	peer := []redis.ClusterNode{
		entry("old", ":0@0", "master,noaddr", "-", "0-5460"),
		entry("peer", "10.0.0.2:6379@16379", "myself,master", "-", "5461-16383"),
		entry("replica", "10.0.0.3:6379@16379", "slave", "old", ""),
		entry("new", "10.0.0.1:6379@16379", "master", "-", ""),
	}

	topology, candidates := mergeViews(seed, [][]redis.ClusterNode{nil, peer}, live)

	if got := ids(candidates); len(got) != 3 || got[2] != "old" {
		t.Fatalf("candidates = %v, want the seed's two entries and the ghost", got)
	}
	var replica redis.ClusterNode
	for _, cn := range topology {
		if cn.ID == "replica" {
			replica = cn
		}
	}
	if replica.Primary != "old" {
		t.Errorf("the replica's primary = %q, want it taken from the peer that knows it", replica.Primary)
	}
	// The peer's own (myself) entry is not added: the nodes know each other from the others' views.
	if len(topology) != 3 {
		t.Errorf("topology has %d entries, want the seed's two and the ghost: %v", len(topology), ids(topology))
	}
}

func TestMergeViewsLeavesWhatOthersSayAboutLiveNodesAlone(t *testing.T) {
	live := map[string]struct{}{"10.0.0.1": {}, "10.0.0.2": {}, "10.0.0.3": {}}
	seed := []redis.ClusterNode{entry("a", "10.0.0.1:6379@16379", "myself,master", "-", "0-100")}
	// Another node lists a live pod as failing, which must not make it a candidate to forget, and a
	// stale entry whose IP is no pod of the cluster, which must.
	other := []redis.ClusterNode{
		entry("b", "10.0.0.2:6379@16379", "master,fail", "-", "101-200"),
		entry("gone", "10.9.9.9:6379@16379", "master,fail", "-", ""),
		entry("shaking", "10.0.0.3:6379@16379", "master,handshake", "-", ""),
	}

	topology, candidates := mergeViews(seed, [][]redis.ClusterNode{other}, live)

	if got := ids(candidates); len(got) != 2 || got[0] != "a" || got[1] != "gone" {
		t.Errorf("candidates = %v, want the seed's own entry and the entry of the pod that is gone", got)
	}
	if len(topology) != 3 {
		t.Errorf("topology = %v, want the seed's entry and the two others that are not in handshake", ids(topology))
	}
}

func TestMergeViewsKeepsTheSeedsOwnAssessment(t *testing.T) {
	live := map[string]struct{}{"10.0.0.1": {}, "10.0.0.2": {}}
	seed := []redis.ClusterNode{
		entry("a", "10.0.0.1:6379@16379", "myself,master", "-", ""),
		entry("b", "10.0.0.2:6379@16379", "master", "-", "0-100"),
	}
	other := []redis.ClusterNode{entry("b", "10.0.0.2:6379@16379", "master,fail", "-", "0-200")}

	topology, _ := mergeViews(seed, [][]redis.ClusterNode{other}, live)

	if topology[1].Flags != "master" || topology[1].Slots != "0-100" {
		t.Errorf("the entry of a node the seed knows changed: %+v", topology[1])
	}
}

func TestClientAddress(t *testing.T) {
	tests := []struct {
		name string
		cn   redis.ClusterNode
		want string
	}{
		{"with the bus port", redis.ClusterNode{Addr: "10.0.0.5:6380@16380", IP: "10.0.0.5"}, "10.0.0.5:6380"},
		{"without the bus port", redis.ClusterNode{Addr: "10.0.0.5:6379", IP: "10.0.0.5"}, "10.0.0.5:6379"},
		{"with a hostname after the bus port", redis.ClusterNode{Addr: "10.0.0.5:6379@16379,redis-0", IP: "10.0.0.5"}, "10.0.0.5:6379"},
		{"without a port", redis.ClusterNode{Addr: "10.0.0.5", IP: "10.0.0.5"}, "10.0.0.5:6379"},
	}
	for _, tc := range tests {
		if got := clientAddress(tc.cn); got != tc.want {
			t.Errorf("%s: clientAddress = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestPickPrimaryForReplica(t *testing.T) {
	topology := []redis.ClusterNode{
		entry("ghost", ":0@0", "master,noaddr", "-", ""),
		entry("a", "10.0.0.1:6379@16379", "myself,master", "-", "0-5460"),
		entry("b", "10.0.0.2:6379@16379", "master", "-", "5461-10922"),
		entry("c", "10.0.0.3:6379@16379", "master", "-", "10923-16383"),
		entry("empty", "10.0.0.4:6379@16379", "master", "-", ""),
		entry("down", "10.0.0.5:6379@16379", "master,fail", "-", ""),
		entry("ra", "10.0.0.6:6379@16379", "slave", "a", ""),
		entry("rb", "10.0.0.7:6379@16379", "slave", "b", ""),
		entry("orphan", "10.0.0.8:6379@16379", "slave", "ghost", ""),
	}

	assigned := map[string]int{}
	if got := pickPrimaryForReplica(topology, "ghost", assigned); got != "c" {
		t.Errorf("got %q, want c, the slot owner without replicas", got)
	}
	assigned["c"]++
	if got := pickPrimaryForReplica(topology, "ghost", assigned); got != "a" {
		t.Errorf("got %q, want a once c has the replica that was moved there (ties go to the lowest ID)", got)
	}

	noOwners := []redis.ClusterNode{
		entry("ghost", ":0@0", "master,noaddr", "-", ""),
		entry("empty", "10.0.0.4:6379@16379", "myself,master", "-", ""),
	}
	if got := pickPrimaryForReplica(noOwners, "ghost", nil); got != "empty" {
		t.Errorf("got %q, want the primary without slots as the last resort", got)
	}
	if got := pickPrimaryForReplica(noOwners[:1], "ghost", nil); got != "" {
		t.Errorf("got %q, want none when no live primary exists", got)
	}
}
