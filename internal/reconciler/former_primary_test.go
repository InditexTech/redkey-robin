// SPDX-FileCopyrightText: 2027 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"slices"
	"testing"

	"github.com/inditextech/redkey-robin/internal/redis"
)

func TestFormerPrimary(t *testing.T) {
	node := func(name, flags, slots string, epoch int) *redis.Node {
		return &redis.Node{Name: name, ID: name, Flags: flags, Slots: slots, ConfigEpoch: epoch}
	}
	primary := func(name, slots string, epoch int) *redis.Node { return node(name, "myself,master", slots, epoch) }
	for _, tc := range []struct {
		name   string
		nodes  []*redis.Node
		want   string
		owners []string
	}{
		{name: "every shard has one owner",
			nodes: []*redis.Node{primary("a", "0-99", 1), primary("b", "100-199", 2), primary("empty", "", 3)}},
		{name: "its replica took the shard over",
			nodes: []*redis.Node{primary("a", "0-99 300", 1), primary("b", "100-199", 2), primary("c", "0-99 300", 3)},
			want:  "a", owners: []string{"c"}},
		{name: "the order of the nodes does not matter",
			nodes: []*redis.Node{primary("c", "0-99", 3), primary("a", "0-99", 1)}, want: "a", owners: []string{"c"}},
		{name: "its slots were shared out afterwards",
			nodes: []*redis.Node{primary("a", "0-99", 1), primary("b", "0-49 100-199", 4), primary("c", "50-99", 5)},
			want:  "a", owners: []string{"b", "c"}},
		{name: "it keeps some slots that nobody else claims",
			nodes: []*redis.Node{primary("a", "0-99", 1), primary("b", "0-49", 4)}},
		{name: "the other claim is the old one of a slot that was moved back",
			nodes: []*redis.Node{primary("a", "0-99", 5), primary("b", "50-149", 4)}},
		{name: "a replica lists the epoch of its primary and owns nothing",
			nodes: []*redis.Node{primary("a", "0-99", 1), node("r", "myself,slave", "", 7)}},
		{name: "a slot that is being imported is not owned yet",
			nodes: []*redis.Node{primary("a", "5", 1), primary("b", "[5-<-a]", 4)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, owners := formerPrimary(tc.nodes)
			name := ""
			if got != nil {
				name = got.Name
			}
			if name != tc.want || !slices.Equal(owners, tc.owners) {
				t.Errorf("got %q taken over by %v, want %q by %v", name, owners, tc.want, tc.owners)
			}
		})
	}
}
