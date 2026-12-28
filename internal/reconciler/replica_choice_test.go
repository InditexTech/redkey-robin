// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"testing"

	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/redis"
)

const (
	linkedInfo = "# Replication\r\nrole:slave\r\nmaster_link_status:up\r\nmaster_sync_in_progress:0\r\n" +
		"master_repl_offset:100\r\n"
	loadingInfo = "# Replication\r\nrole:slave\r\nmaster_link_status:down\r\nmaster_sync_in_progress:1\r\n" +
		"master_repl_offset:100\r\n"
)

// startFollower starts a node that says that it is a replica of the primary, with the given INFO replication.
func startFollower(t *testing.T, id, primaryID, info string) *stubNode {
	t.Helper()
	n := startStubNode(t, id)
	n.info = info
	n.nodes = fmt.Sprintf("%s %s@1%d myself,slave %s 0 0 1 connected\n", id, n.addr(), n.port(), primaryID)
	return n
}

// A primary with a replica more than it needs gives one up to a primary that has none. The one that goes is wiped, so it
// must be the one that has not synced, wherever it is in the list (redkey-robin#237).
func TestSetReplicasMovesTheFollowerThatHoldsNoCopy(t *testing.T) {
	synced := startFollower(t, "synced", "id-crowded", linkedInfo)
	fresh := startFollower(t, "fresh", "id-crowded", loadingInfo)
	replica := func(name string, s *stubNode) *redis.Node {
		n := redis.NewNode(name, s.addr(), "")
		n.ID = name
		t.Cleanup(func() { _ = n.Close() })
		return n
	}
	cr := &ClusterReconciler{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}

	// The stub refuses the CONFIG SET that goes before the CLUSTER REPLICATE: who gets it is who was chosen.
	_ = cr.setReplicas(context.Background(), []*redis.Node{primaryNode("crowded"), primaryNode("short")},
		[]*redis.Node{replica("fresh", fresh), replica("synced", synced)}, 1)

	if synced.received("CONFIG SET") || !fresh.received("CONFIG SET") {
		t.Fatalf("the replica that holds the copy must stay: synced moved=%v, fresh moved=%v",
			synced.received("CONFIG SET"), fresh.received("CONFIG SET"))
	}
}

func TestReplicaSpreadMovesTheFollowerThatHoldsNoCopy(t *testing.T) {
	synced := startFollower(t, "synced", "crowded", linkedInfo)
	fresh := startFollower(t, "fresh", "crowded", loadingInfo)
	at := map[string]string{"10.0.0.3:6379": synced.addr(), "10.0.0.4:6379": fresh.addr()}
	hr := NewHealthReconciler(nil, func(addr, password string) *redis.Client {
		return redis.NewClient(at[addr], password)
	}, config.NewRuntimeConfig(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	report := &health.Report{ClusterNodes: []redis.ClusterNode{
		{ID: "crowded", IP: "10.0.0.1", Flags: "master", Slots: "0-8191"},
		{ID: "short", IP: "10.0.0.2", Flags: "master", Slots: "8192-16383"},
		{ID: "synced", IP: "10.0.0.3", Flags: "slave", Primary: "crowded"},
		{ID: "fresh", IP: "10.0.0.4", Flags: "slave", Primary: "crowded"},
	}}

	_, _ = hr.remediateReplicaSpread(context.Background(), report, nil, "", 2, 1)

	if synced.received("CONFIG SET") || !fresh.received("CONFIG SET") {
		t.Fatalf("the replica that holds the copy must stay: synced moved=%v, fresh moved=%v",
			synced.received("CONFIG SET"), fresh.received("CONFIG SET"))
	}
}

func TestPickSurplusReplicas(t *testing.T) {
	primaries := map[string]string{"a": "", "b": "", "c": ""}
	of := func(id, primary string) replicaInfo { return replicaInfo{id: id, primaryID: primary} }
	for name, tc := range map[string]struct {
		replicas []replicaInfo
		wanted   int
		n        int
		want     []string
	}{
		"not the only replica of a shard": {
			[]replicaInfo{of("a1", "a"), of("b1", "b"), of("b2", "b"), of("b3", "b"), of("c1", "c")}, 1, 1, []string{"b1"}},
		"never below what a shard needs": {
			[]replicaInfo{of("a1", "a"), of("b1", "b"), of("b2", "b"), of("c1", "c")}, 1, 3, []string{"b1"}},
		"one at a time from the one with the most": {
			[]replicaInfo{of("a1", "a"), of("a2", "a"), of("b1", "b"), of("b2", "b"), of("b3", "b")}, 1, 2, []string{"b1", "a1"}},
		"one that follows an unknown primary goes last": {
			[]replicaInfo{of("x1", "gone"), of("a1", "a"), of("a2", "a")}, 1, 2, []string{"a1", "x1"}},
		"without replicas wanted every one is surplus": {[]replicaInfo{of("a1", "a")}, 0, 1, []string{"a1"}},
	} {
		got := make([]string, 0, tc.n)
		for _, r := range pickSurplusReplicas(tc.replicas, primaries, tc.wanted, tc.n) {
			got = append(got, r.id)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: picked %v, want %v", name, got, tc.want)
		}
	}
}
