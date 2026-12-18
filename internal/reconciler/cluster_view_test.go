// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"slices"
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

func TestBestViewIndex(t *testing.T) {
	full := []redis.ClusterNode{member("a", "master"), member("b", "master"), member("c", "master")}
	alone := []redis.ClusterNode{member("new0", "myself,master")}

	cases := []struct {
		name  string
		views [][]redis.ClusterNode
		want  int
	}{
		{"all agree: the first wins the tie", [][]redis.ClusterNode{full, full, full}, 0},
		{"ordinal 0 recreated empty: another view stands for the cluster", [][]redis.ClusterNode{alone, full, full}, 1},
		{"a view that could not be read is skipped", [][]redis.ClusterNode{nil, alone, full}, 2},
		{"no view", [][]redis.ClusterNode{nil, nil}, -1},
		{"no nodes", nil, -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := bestViewIndex(tc.views); got != tc.want {
				t.Fatalf("bestViewIndex = %d, want %d", got, tc.want)
			}
		})
	}
}

// A scale-down completed while a primary that it removes still owned slots: the pod was being deleted, so it was not
// among the nodes, and cluster_state was still ok because the node was not even fail? yet (#144).
func TestUnservedSlotOwners(t *testing.T) {
	owner := func(id, flags, slots string) redis.ClusterNode {
		return redis.ClusterNode{ID: id, Flags: flags, Slots: slots}
	}
	members := []*redis.Node{{Name: "c-0", ID: "a"}, {Name: "c-1", ID: "b"}, {Name: "c-2", ID: "c"}}
	healthy := []redis.ClusterNode{
		owner("a", "myself,master", "0-5460"), owner("b", "master", "5461-10922"), owner("c", "master", "10923-16383"),
		owner("r", "slave", ""),
	}
	ids := func(owners []redis.ClusterNode) []string {
		out := make([]string, 0, len(owners))
		for _, o := range owners {
			out = append(out, o.ID)
		}
		return out
	}

	cases := []struct {
		name  string
		views [][]redis.ClusterNode
		want  []string
	}{
		{"every owner is a healthy member", [][]redis.ClusterNode{healthy, healthy}, []string{}},
		{
			name: "a removed primary that is still connected owns slots",
			views: [][]redis.ClusterNode{{
				owner("a", "myself,master", "0-4095"), owner("b", "master", "5461-10922"),
				owner("c", "master", "10923-16383"), owner("d", "master", "4096-5460"),
			}},
			want: []string{"d"},
		},
		{
			name: "only one view still lists the removed owner",
			views: [][]redis.ClusterNode{healthy, {
				owner("a", "master", "0-4095"), owner("b", "myself,master", "5461-10922"),
				owner("c", "master", "10923-16383"), owner("d", "master", "4096-5460"),
			}},
			want: []string{"d"},
		},
		{
			name: "a member that owns slots is failing or has no address",
			views: [][]redis.ClusterNode{{
				owner("a", "myself,master", "0-5460"), owner("b", "master,fail?", "5461-10922"),
				owner("c", "master,noaddr", "10923-16383"),
			}, {
				owner("a", "master,fail", "0-5460"), owner("b", "myself,master", "5461-10922"),
			}},
			want: []string{"b", "c", "a"},
		},
		{
			name: "failing replicas and slotless primaries are not owners",
			views: [][]redis.ClusterNode{append(slices.Clone(healthy),
				owner("x", "slave,fail", ""), owner("y", "master,fail,noaddr", ""), owner("z", "master", "[100-<-a]"))},
			want: []string{},
		},
		{
			name: "an owner listed by several views is returned once",
			views: [][]redis.ClusterNode{
				append(slices.Clone(healthy[1:]), owner("d", "master,fail", "0-5460")),
				append(slices.Clone(healthy[1:]), owner("d", "master,fail", "0-5460")),
			},
			want: []string{"d"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ids(unservedSlotOwners(tc.views, members)); !slices.Equal(got, tc.want) {
				t.Fatalf("unservedSlotOwners = %v, want %v", got, tc.want)
			}
		})
	}
}
