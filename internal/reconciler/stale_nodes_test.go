// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"

	"github.com/inditextech/redkey-robin/internal/redis"
)

func TestShouldResetStaleNode(t *testing.T) {
	pristine := redis.NodeState{ID: "new", KnownNodes: 1}
	staleReplica := redis.NodeState{ID: "old", IsReplica: true, KnownNodes: 4, DBSize: 100}
	knowsPeers := redis.NodeState{ID: "old", KnownNodes: 4}
	ownsSlots := redis.NodeState{ID: "old", KnownNodes: 1, OwnsSlots: true}
	hasKeys := redis.NodeState{ID: "old", KnownNodes: 1, DBSize: 3}
	memberMaster := redis.NodeState{ID: "m", KnownNodes: 4}

	tests := []struct {
		name         string
		state        redis.NodeState
		isMember     bool
		mustBeMaster bool
		metByRobin   bool
		want         bool
	}{
		{"non-member pristine pod is left alone", pristine, false, true, false, false},
		{"non-member stale replica is reset", staleReplica, false, true, false, true},
		{"non-member stale replica is reset even when a replica is expected", staleReplica, false, false, false, true},
		{"non-member knowing peers is reset", knowsPeers, false, false, false, true},
		{"non-member owning slots is reset", ownsSlots, false, false, false, true},
		{"non-member holding keys is reset", hasKeys, false, false, false, true},
		{"member master is never reset (idempotent after meet)", memberMaster, true, true, false, false},
		{"member replica is kept when a replica is acceptable", staleReplica, true, false, false, false},
		{"member replica is reset when a master is required (stuck cluster recovery)", staleReplica, true, true, false, true},
		// redkey-robin#151: the pass after Robin met an extra pod, the members may not list it yet.
		{"non-member that Robin met, an empty primary knowing peers, is left alone", knowsPeers, false, false, true, false},
		{"non-member that Robin met, as the extra primary, is left alone", knowsPeers, false, true, true, false},
		{"non-member that Robin met but is a replica is reset", staleReplica, false, false, true, true},
		{"non-member that Robin met but owns slots is reset", ownsSlots, false, false, true, true},
		{"non-member that Robin met but holds keys is reset", hasKeys, false, false, true, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := shouldResetStaleNode(tt.state, tt.isMember, tt.mustBeMaster, tt.metByRobin); got != tt.want {
				t.Fatalf("shouldResetStaleNode() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestClusterMembershipContains(t *testing.T) {
	m := clusterMembership{
		ids:          map[string]struct{}{"abc": {}},
		handshakeIPs: map[string]struct{}{"10.0.0.9": {}},
	}
	if !m.contains("abc", "10.0.0.1:6379") {
		t.Error("expected established member to be contained")
	}
	if !m.contains("tmp", "10.0.0.9:6379") {
		t.Error("expected node mid-handshake (matched by IP) to be contained")
	}
	if m.contains("old", "10.0.0.5:6379") {
		t.Error("expected unknown node not to be contained")
	}
}

// The membership is the union of the views of the nodes that were in the cluster: a pod recreated
// empty knows only itself, and must not make the others look like strangers.
func TestClusterMembershipAddUnitesViews(t *testing.T) {
	m := clusterMembership{ids: map[string]struct{}{}, handshakeIPs: map[string]struct{}{}}
	m.add([]redis.ClusterNode{{ID: "n0", Flags: "myself,master"}})
	m.add([]redis.ClusterNode{
		{ID: "n1", Flags: "myself,master"},
		{ID: "n2", Flags: "master"},
		{ID: "n3", Flags: "master"},
		{ID: "tmp", Flags: "handshake", IP: "10.0.0.9"},
		{ID: "gone", Flags: "slave,noaddr"},
	})

	for _, id := range []string{"n0", "n1", "n2", "n3"} {
		if !m.contains(id, "10.0.0.1:6379") {
			t.Errorf("%s is listed by one of the views and must be a member", id)
		}
	}
	if !m.contains("other", "10.0.0.9:6379") {
		t.Error("a node in handshake must be matched by its IP")
	}
	if m.contains("gone", "10.0.0.7:6379") {
		t.Error("an entry without an address is not a member")
	}
	if m.contains("old", "10.0.0.5:6379") {
		t.Error("a node that no view lists is not a member")
	}
}

// The extra pods that Robin met are remembered for the upgrade of one configuration only: a pod of another upgrade
// with the same ID (a retained PVC) is judged by what it is.
func TestMetExtraIsScopedToTheUpgradeOfOneConfiguration(t *testing.T) {
	cr := &ClusterReconciler{}
	first := &redisv1.RedkeyConfig{ObjectMeta: metav1.ObjectMeta{UID: "uid-1"}}
	second := &redisv1.RedkeyConfig{ObjectMeta: metav1.ObjectMeta{UID: "uid-2"}}
	if cr.metExtra(first, "a") {
		t.Fatal("nothing was met yet")
	}
	cr.recordMetExtra(first, []string{"a", "b"})
	if !cr.metExtra(first, "a") || !cr.metExtra(first, "b") || cr.metExtra(first, "c") {
		t.Fatal("the IDs met for the upgrade must be remembered, and only those")
	}
	if cr.metExtra(second, "a") {
		t.Fatal("an ID met for the upgrade of another configuration must not count")
	}
	cr.recordMetExtra(second, []string{"c"})
	if cr.metExtra(second, "a") || !cr.metExtra(second, "c") {
		t.Fatal("a new upgrade starts with no met IDs")
	}
}
