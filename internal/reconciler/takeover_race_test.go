// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
	"testing"

	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// The slots of a dead primary have a new owner only when nodes with a higher config epoch own all of them: a node
// that comes back with an old configuration claims them too, and a migration takes only a part (redkey-robin#260).
func TestTakenOver(t *testing.T) {
	type claim struct {
		flags, slots string
		epoch        int
	}
	dead := redis.ClusterNode{ID: victimNodeID, IP: "10.0.0.1", Flags: "master", Slots: "0-99", Epoch: 5}
	for name, tc := range map[string]struct {
		claims []claim
		want   bool
	}{
		"a newer primary owns them":            {[]claim{{"myself,master", "0-99", 6}}, true},
		"two newer primaries share them":       {[]claim{{"myself,master", "0-49", 6}, {"myself,master", "50-99 200", 7}}, true},
		"a newer primary owns a part":          {[]claim{{"myself,master", "0-49", 6}}, false},
		"an older configuration claims them":   {[]claim{{"myself,master", "0-99", 4}}, false},
		"only another node says who owns them": {[]claim{{"master", "0-99", 6}}, false},
		"its replica has not been elected":     {[]claim{{"myself,slave", "", 5}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			nodes := make([]health.Node, 0, len(tc.claims))
			for i, c := range tc.claims {
				n := startStubNode(t, otherNodeID)
				n.nodes = fmt.Sprintf("%s %s@1%d %s - 0 0 %d connected %s\n", otherNodeID, n.addr(), n.port(), c.flags, c.epoch, c.slots)
				nodes = append(nodes, health.Node{Name: fmt.Sprint(i), Addr: n.addr()})
			}
			if got := newMembershipHealer().takenOver(context.Background(), nodes, dead, ""); got != tc.want {
				t.Errorf("takenOver = %t, want %t", got, tc.want)
			}
		})
	}
}

// The seed lists the node as a replica of the new primary, with the epoch of that one, and another view, older, as the
// owner of the slots: with the epoch of the seed the new primary would not be newer than it.
func TestMergeViewsTakesTheEpochWithTheSlots(t *testing.T) {
	seed := []redis.ClusterNode{{ID: victimNodeID, IP: "10.0.0.1", Flags: "slave", Primary: otherNodeID, Epoch: 6}}
	older := []redis.ClusterNode{{ID: victimNodeID, IP: "10.0.0.1", Flags: "master", Primary: "-", Epoch: 5, Slots: "0-99"}}

	_, entries := mergeViews(seed, [][]redis.ClusterNode{nil, older}, nil)

	if len(entries) != 1 || entries[0].Slots != "0-99" || entries[0].Epoch != 5 {
		t.Fatalf("entries = %+v, want the slots of the older view with its epoch", entries)
	}
}
