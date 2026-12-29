// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"testing"

	"github.com/inditextech/redkey-robin/internal/health"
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

// redkey-robin#246: once the other nodes forgot a primary, only its replica says which primary it follows.
func TestMergeViewsTakesTheForgottenPrimaryFromItsReplica(t *testing.T) {
	live := map[string]struct{}{"10.0.0.1": {}, "10.0.0.2": {}}
	seed := []redis.ClusterNode{
		entry("a", "10.0.0.1:6379@16379", "myself,master", "-", "5461-16383"),
		entry("replica", "10.0.0.2:6379@16379", "slave", "-", ""),
	}
	replica := []redis.ClusterNode{
		entry("replica", "10.0.0.2:6379@16379", "myself,slave", "gone", ""),
		entry("gone", "10.9.9.9:6379@16379", "master,fail?", "-", "0-5460"),
		entry("a", "10.0.0.1:6379@16379", "master", "-", "5461-16383"),
	}

	topology, candidates := mergeViews(seed, [][]redis.ClusterNode{nil, replica}, live)

	if topology[1].Primary != "gone" {
		t.Errorf("the replica's primary = %q, want the one that the replica says it follows", topology[1].Primary)
	}
	if got := ids(candidates); len(got) != 3 || got[2] != "gone" {
		t.Errorf("candidates = %v, want the dead primary among them", got)
	}
}

// viewOf is the CLUSTER NODES of the node at self, which lists the nodes at others.
func viewOf(self string, others ...string) []redis.ClusterNode {
	view := make([]redis.ClusterNode, 0, 1+len(others))
	view = append(view, entry("id-"+self, self+":6379@16379", "myself,master", "-", ""))
	for _, ip := range others {
		view = append(view, entry("id-"+ip, ip+":6379@16379", "master", "-", ""))
	}
	return view
}

func podsAt(ips ...string) []health.Node {
	nodes := make([]health.Node, 0, len(ips))
	for _, ip := range ips {
		nodes = append(nodes, health.Node{Name: ip, Addr: ip + ":6379"})
	}
	return nodes
}

func setOf(ips ...string) map[string]struct{} {
	out := make(map[string]struct{}, len(ips))
	for _, ip := range ips {
		out[ip] = struct{}{}
	}
	return out
}

// A node that every other node forgot is still in its own view: when it is the seed, the seed's view says that all
// is well, and only the views of the others show that nobody knows it.
func TestPodsUnknownToSomeNodeFindsASeedTheOthersForgot(t *testing.T) {
	nodes := podsAt("10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4")
	views := [][]redis.ClusterNode{
		viewOf("10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"),
		viewOf("10.0.0.2", "10.0.0.3", "10.0.0.4"),
		viewOf("10.0.0.3", "10.0.0.2", "10.0.0.4"),
		viewOf("10.0.0.4", "10.0.0.2", "10.0.0.3"),
	}
	clusterIPs := setOf("10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4")

	got := podsUnknownToSomeNode(nodes, views, clusterIPs)

	if len(got) != 1 {
		t.Fatalf("unknown = %v, want only the seed", got)
	}
	if _, ok := got["10.0.0.1"]; !ok {
		t.Errorf("unknown = %v, want the seed 10.0.0.1", got)
	}
}

func TestPodsUnknownToSomeNodeFindsANodeOnlySomeOthersForgot(t *testing.T) {
	nodes := podsAt("10.0.0.1", "10.0.0.2", "10.0.0.3")
	views := [][]redis.ClusterNode{
		viewOf("10.0.0.1", "10.0.0.2", "10.0.0.3"),
		viewOf("10.0.0.2", "10.0.0.1", "10.0.0.3"),
		viewOf("10.0.0.3", "10.0.0.1"),
	}

	got := podsUnknownToSomeNode(nodes, views, setOf("10.0.0.1", "10.0.0.2", "10.0.0.3"))

	if _, ok := got["10.0.0.2"]; !ok || len(got) != 1 {
		t.Errorf("unknown = %v, want only 10.0.0.2, which 10.0.0.3 does not list", got)
	}
}

func TestPodsUnknownToSomeNodeIsEmptyWhenEveryoneAgrees(t *testing.T) {
	nodes := podsAt("10.0.0.1", "10.0.0.2", "10.0.0.3")
	views := [][]redis.ClusterNode{
		viewOf("10.0.0.1", "10.0.0.2", "10.0.0.3"),
		viewOf("10.0.0.2", "10.0.0.1", "10.0.0.3"),
		viewOf("10.0.0.3", "10.0.0.1", "10.0.0.2"),
	}

	if got := podsUnknownToSomeNode(nodes, views, setOf("10.0.0.1", "10.0.0.2", "10.0.0.3")); len(got) != 0 {
		t.Errorf("unknown = %v, want none", got)
	}
}

// What is not a reader, or is not in the cluster yet, must not make healing meet every pod on every cycle.
func TestPodsUnknownToSomeNodeIgnoresNodesThatCannotTell(t *testing.T) {
	nodes := podsAt("10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4", "10.0.0.5")
	views := [][]redis.ClusterNode{
		viewOf("10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"),
		nil,                // could not be queried
		viewOf("10.0.0.3"), // lists no other node: not a reader (isolatedMembers is for the ones that the seed lists)
		viewOf("10.0.0.4", "10.0.0.1", "10.0.0.2", "10.0.0.3"),
		viewOf("10.0.0.5"), // not in the seed's view either
	}
	clusterIPs := setOf("10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4")

	if got := podsUnknownToSomeNode(nodes, views, clusterIPs); len(got) != 0 {
		t.Errorf("unknown = %v, want none: the pod that the seed does not list is for the seed's view to meet", got)
	}
}

// A node that was reset lists only itself, while the nodes that listed it before still do: the seed's view cannot
// tell that it is cut off from the cluster, and nothing else would meet it (redkey-robin#203).
func TestIsolatedMembersFindsAMemberThatListsNoOtherNode(t *testing.T) {
	nodes := podsAt("10.0.0.1", "10.0.0.2", "10.0.0.3")
	views := [][]redis.ClusterNode{
		viewOf("10.0.0.1", "10.0.0.2", "10.0.0.3"),
		viewOf("10.0.0.2", "10.0.0.1", "10.0.0.3"),
		viewOf("10.0.0.3"),
	}

	got := isolatedMembers(nodes, views, setOf("10.0.0.1", "10.0.0.2", "10.0.0.3"))

	if _, ok := got["10.0.0.3"]; !ok || len(got) != 1 {
		t.Errorf("isolated = %v, want only 10.0.0.3, which lists no other node", got)
	}
}

// There is nobody to meet a node from when the seed lists nothing else, and asking for it would report a change in
// every cycle, which ends the cycle before the operation in progress can run (redkey-robin#146).
func TestIsolatedMembersIgnoresWhatNobodyCouldMeetOrCannotTell(t *testing.T) {
	tests := []struct {
		name       string
		nodes      []health.Node
		views      [][]redis.ClusterNode
		clusterIPs map[string]struct{}
	}{
		{
			name:       "a cluster of one node",
			nodes:      podsAt("10.0.0.1"),
			views:      [][]redis.ClusterNode{viewOf("10.0.0.1")},
			clusterIPs: setOf("10.0.0.1"),
		},
		{
			name:  "a seed that lists no other node, with the rest of the pods not in its view",
			nodes: podsAt("10.0.0.1", "10.0.0.2"),
			views: [][]redis.ClusterNode{
				viewOf("10.0.0.1"),
				viewOf("10.0.0.2", "10.0.0.1"),
			},
			clusterIPs: setOf("10.0.0.1"),
		},
		{
			name:  "a node that did not answer",
			nodes: podsAt("10.0.0.1", "10.0.0.2", "10.0.0.3"),
			views: [][]redis.ClusterNode{
				viewOf("10.0.0.1", "10.0.0.2", "10.0.0.3"),
				viewOf("10.0.0.2", "10.0.0.1", "10.0.0.3"),
				nil,
			},
			clusterIPs: setOf("10.0.0.1", "10.0.0.2", "10.0.0.3"),
		},
		{
			name:  "a node that lists no other node and that the seed does not list",
			nodes: podsAt("10.0.0.1", "10.0.0.2", "10.0.0.3"),
			views: [][]redis.ClusterNode{
				viewOf("10.0.0.1", "10.0.0.2"),
				viewOf("10.0.0.2", "10.0.0.1"),
				viewOf("10.0.0.3"),
			},
			clusterIPs: setOf("10.0.0.1", "10.0.0.2"),
		},
		{
			name:  "every node lists the others",
			nodes: podsAt("10.0.0.1", "10.0.0.2", "10.0.0.3"),
			views: [][]redis.ClusterNode{
				viewOf("10.0.0.1", "10.0.0.2", "10.0.0.3"),
				viewOf("10.0.0.2", "10.0.0.1", "10.0.0.3"),
				viewOf("10.0.0.3", "10.0.0.1", "10.0.0.2"),
			},
			clusterIPs: setOf("10.0.0.1", "10.0.0.2", "10.0.0.3"),
		},
	}
	for _, tc := range tests {
		if got := isolatedMembers(tc.nodes, tc.views, tc.clusterIPs); len(got) != 0 {
			t.Errorf("%s: isolated = %v, want none", tc.name, got)
		}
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

// `nofailover` is the flag of a node that is kept from taking a shard over (ClusterReplicateGuarded, and the upgrade
// engine for the reserve pods of a persistent cluster without replicas), and it contains "fail": a substring match
// took such a node for a failing one, so the sweep that turns the setting off skipped it for good and the topology check
// of the chaos framework failed in four jobs of run 52144523785 (redkey-robin#233).
func TestFlagsAreComparedWhole(t *testing.T) {
	for flags, failing := range map[string]bool{
		"master":                   false,
		"myself,master,nofailover": false,
		"slave,nofailover":         false,
		"slave,nofailover,noaddr":  false,
		"master,fail":              true,
		"master,fail?":             true,
		"slave,nofailover,fail":    true,
		"slave,nofailover,fail?":   true,
		"myself,slave,handshake":   false,
		"master,noaddr":            false,
		"":                         false,
	} {
		if got := hasFailFlag(flags); got != failing {
			t.Errorf("hasFailFlag(%q) = %v, want %v", flags, got, failing)
		}
	}
}

func TestLiveNodeIPsKeepsTheNodesThatCarryNoFailover(t *testing.T) {
	view := []redis.ClusterNode{
		entry("primary", "10.0.0.1:6379@16379", "myself,master,nofailover", "-", "0-100"),
		entry("replica", "10.0.0.2:6379@16379", "slave,nofailover", "primary", ""),
		entry("plain", "10.0.0.3:6379@16379", "slave", "primary", ""),
		entry("failing", "10.0.0.4:6379@16379", "slave,nofailover,fail", "primary", ""),
		entry("suspected", "10.0.0.5:6379@16379", "master,fail?", "-", ""),
		entry("ghost", ":0@0", "master,noaddr", "-", ""),
		entry("joining", "10.0.0.6:6379@16379", "master,handshake", "-", ""),
	}
	live := liveNodeIPs(view)
	for _, ip := range []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"} {
		if !live[ip] {
			t.Errorf("%s is alive and was left out: %v", ip, live)
		}
	}
	for _, ip := range []string{"10.0.0.4", "10.0.0.5", "10.0.0.6"} {
		if live[ip] {
			t.Errorf("%s is not alive and was kept: %v", ip, live)
		}
	}
}
