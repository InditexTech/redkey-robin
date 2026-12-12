// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"testing"

	"github.com/inditextech/redkey-robin/internal/redis"
)

func view(name string, members ...redis.ClusterNode) clusterView {
	return clusterView{node: &redis.Node{Name: name}, members: members}
}

func member(id, flags string) redis.ClusterNode { return redis.ClusterNode{ID: id, Flags: flags} }

func TestBestClusterView(t *testing.T) {
	full := func(name string) clusterView {
		return view(name, member("a", "master"), member("b", "master"), member("c", "master"),
			member("d", "slave"), member("e", "slave"), member("f", "slave"))
	}
	cases := []struct {
		name  string
		views []clusterView
		want  string
	}{
		{
			name:  "all agree: the first wins the tie",
			views: []clusterView{full("c-0"), full("c-1"), full("c-2")},
			want:  "c-0",
		},
		{
			name: "ordinal 0 recreated empty and isolated: another view stands for the cluster",
			views: []clusterView{
				view("c-0", member("new0", "myself,master")),
				full("c-1"), full("c-2"),
			},
			want: "c-1",
		},
		{
			name: "failing, handshake and noaddr entries do not count",
			views: []clusterView{
				view("c-0", member("a", "master"), member("old", "master,fail"), member("x", "handshake"),
					member("y", "noaddr,master"), member("z", "slave,fail?")),
				view("c-1", member("a", "master"), member("b", "master"), member("c", "slave")),
			},
			want: "c-1",
		},
		{
			name: "the view that knows more live members wins",
			views: []clusterView{
				view("c-0", member("a", "master"), member("b", "master")),
				view("c-1", member("a", "master"), member("b", "master"), member("c", "slave")),
			},
			want: "c-1",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := bestClusterView(tc.views)
			if !ok || got.node.Name != tc.want {
				t.Fatalf("bestClusterView picked %q (ok=%v), want %q", got.node.Name, ok, tc.want)
			}
		})
	}
}

func TestBestClusterViewWithoutViews(t *testing.T) {
	if _, ok := bestClusterView(nil); ok {
		t.Fatal("expected no view")
	}
}
