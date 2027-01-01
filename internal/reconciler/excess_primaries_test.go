// SPDX-FileCopyrightText: 2027 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"io"
	"log/slog"
	"maps"
	"testing"

	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// With fewer slot owners than primaries desired, the surplus empty primaries were only offered to the slot owners. When
// those had their replicas, none was demoted and the operation never ended (redkey-robin#263).
func TestExcessEmptyPrimariesFollowThePrimariesThatNeedReplicas(t *testing.T) {
	owner := func(id string) redis.ClusterNode {
		return redis.ClusterNode{ID: id, Flags: "master", State: "connected", Slots: "0-100"}
	}
	empty := func(id string) redis.ClusterNode {
		return redis.ClusterNode{ID: id, Flags: "master", State: "connected"}
	}
	failing := func(id string) redis.ClusterNode {
		return redis.ClusterNode{ID: id, Flags: "master,fail?", State: "connected"}
	}
	replica := func(id, of string) redis.ClusterNode {
		return redis.ClusterNode{ID: id, Flags: "slave", State: "connected", Primary: of}
	}
	for _, tc := range []struct {
		name      string
		view      []redis.ClusterNode
		primaries int
		replicas  int
		nodes     map[string]string
		want      map[string]string
	}{
		{
			name:      "the slot owners have their replicas: one empty primary follows the other",
			view:      []redis.ClusterNode{owner("a"), owner("b"), empty("x"), empty("y"), replica("ra", "a"), replica("rb", "b")},
			primaries: 3, replicas: 1,
			want: map[string]string{"x": "y"},
		},
		{
			name:      "a slot owner without a replica goes first",
			view:      []redis.ClusterNode{owner("a"), owner("b"), empty("x"), empty("y"), empty("z"), replica("ra", "a")},
			primaries: 3, replicas: 1,
			want: map[string]string{"x": "b", "y": "z"},
		},
		{
			name:      "the empty primary that already has a replica stays",
			view:      []redis.ClusterNode{owner("a"), owner("b"), empty("x"), empty("y"), replica("rb", "b"), replica("rx", "x")},
			primaries: 3, replicas: 1,
			want: map[string]string{"y": "a"},
		},
		{
			name: "two replicas per primary",
			view: []redis.ClusterNode{
				owner("a"), empty("x"), empty("y"), empty("z"), empty("w"), replica("r1", "a"),
			},
			primaries: 2, replicas: 2,
			want: map[string]string{"x": "a", "y": "w", "z": "w"},
		},
		{
			name: "the one on another node is given to the slot owner",
			view: []redis.ClusterNode{
				owner("a"), owner("b"), empty("x"), empty("y"), empty("z"), replica("ra", "a"),
			},
			primaries: 3, replicas: 1,
			nodes: map[string]string{"b": "n1", "x": "n1", "y": "n2", "z": "n2"},
			want:  map[string]string{"y": "b", "x": "z"},
		},
		{
			name:      "the only one that answers stays, and is not pointed at one that does not",
			view:      []redis.ClusterNode{owner("a"), owner("b"), failing("x"), empty("y"), replica("ra", "a"), replica("rb", "b")},
			primaries: 3, replicas: 1,
		},
		{
			name:      "a slot owner gets its replica while another empty primary does not answer",
			view:      []redis.ClusterNode{owner("a"), owner("b"), failing("x"), empty("y"), replica("ra", "a")},
			primaries: 3, replicas: 1,
			want: map[string]string{"y": "b"},
		},
		{
			name:      "no replicas desired: nothing to follow",
			view:      []redis.ClusterNode{owner("a"), empty("x"), empty("y")},
			primaries: 2, replicas: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stubs := map[string]*stubNode{}
			for i := range tc.view {
				n := &tc.view[i]
				n.IP = "ip-" + n.ID
				stubs[listedAddr(*n)] = startFollower(t, n.ID, "", "role:master\r\nmaster_repl_offset:0\r\n")
			}
			hr := NewHealthReconciler(nil, func(addr, password string) *redis.Client {
				return redis.NewClient(stubs[addr].addr(), password)
			}, config.NewRuntimeConfig(), slog.New(slog.NewTextHandler(io.Discard, nil)))
			hr.placements = func(context.Context) placements {
				nodes := map[string]string{}
				for id, node := range tc.nodes {
					nodes["ip-"+id] = node
				}
				return onNodes(nodes)
			}

			changed, err := hr.remediateReplicaSpread(context.Background(),
				&health.Report{ClusterNodes: tc.view}, nil, "", tc.primaries, tc.replicas)
			if err != nil {
				t.Fatal(err)
			}

			got := map[string]string{}
			for _, s := range stubs {
				for _, args := range s.commandsOf("CLUSTER REPLICATE") {
					got[s.id] = args[2]
				}
			}
			if !maps.Equal(got, tc.want) || changed != (len(tc.want) > 0) {
				t.Errorf("demoted %v (changed %v), want %v", got, changed, tc.want)
			}
		})
	}
}
