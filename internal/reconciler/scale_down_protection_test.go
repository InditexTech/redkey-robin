// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"slices"
	"testing"

	"github.com/inditextech/redkey-robin/internal/redis"
)

// A replica that sits on a pod the shrink deletes can hold the only copy of its shard. When its primary does not
// answer (a fault has just hit it, or its pod is being deleted) it is not removed: the healing of the next cycle takes
// the shard over with it (redkey-robin#224).
func TestReplicasOfUnknownPrimaries(t *testing.T) {
	cases := []struct {
		name   string
		nodes  []string // the nodes that answered
		remove []string // the nodes the scale-down is about to remove
		want   []string
	}{
		{
			name:   "the primary of the replica answers",
			nodes:  []string{"0:M", "1:M", "2:M", "3:R0", "6:R2"},
			remove: []string{"6"},
		},
		{
			name:   "the primary of the replica does not answer",
			nodes:  []string{"0:M", "1:M", "3:R0", "6:R2"},
			remove: []string{"6"},
			want:   []string{"c-6"},
		},
		{
			name:   "a replica of a primary that is drained and answers is released",
			nodes:  []string{"0:M", "1:M", "2:E", "7:R2"},
			remove: []string{"7"},
		},
		{
			name:   "only the replicas whose primary does not answer are kept back",
			nodes:  []string{"0:M", "1:M", "4:R0", "6:R2", "7:R3"},
			remove: []string{"4", "6", "7"},
			want:   []string{"c-6", "c-7"},
		},
		{
			name:   "primaries are never held back",
			nodes:  []string{"0:M", "1:M", "5:E"},
			remove: []string{"5"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			nodes := scaleDownLayout(tc.nodes...)
			var remove []*redis.Node
			for _, n := range nodes {
				if slices.Contains(tc.remove, n.Name[len("c-"):]) {
					remove = append(remove, n)
				}
			}
			got := names(replicasOfUnknownPrimaries(nodes, remove))
			if !slices.Equal(got, tc.want) && (len(got) > 0 || len(tc.want) > 0) {
				t.Fatalf("replicas held back = %v, want %v", got, tc.want)
			}
		})
	}
}
