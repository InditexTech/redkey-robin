// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/inditextech/redkey-robin/internal/redis"
)

// clusterView is the CLUSTER NODES output of one node.
type clusterView struct {
	node    *redis.Node
	members []redis.ClusterNode
}

// liveMembers counts the entries of the view that are members of the cluster right now: not in
// handshake, without address or failing.
func (v clusterView) liveMembers() int {
	live := 0
	for _, m := range v.members {
		if m.ID == "" {
			continue
		}
		flags := strings.Split(m.Flags, ",")
		dead := false
		for _, f := range flags {
			switch f {
			case "handshake", "noaddr", "fail", "fail?":
				dead = true
			}
		}
		if !dead {
			live++
		}
	}
	return live
}

// bestClusterView returns the view that knows the most live members, the lowest position winning a
// tie. A pod recreated empty (an ephemeral pod, or a persistent one that lost its state) is a
// cluster of one node until it is met again, so its view must not stand for the cluster; whichever
// ordinal it has. It reports false when there are no views.
func bestClusterView(views []clusterView) (clusterView, bool) {
	best := -1
	bestLive := -1
	for i, v := range views {
		if live := v.liveMembers(); live > bestLive {
			best, bestLive = i, live
		}
	}
	if best < 0 {
		return clusterView{}, false
	}
	return views[best], true
}

// bestViewIndex returns the position of the view that knows the most live members, the lowest position
// winning a tie, or -1 when no view could be read (a nil view). It is bestClusterView over plain views, for
// the callers that hold them next to the list of nodes they were read from.
func bestViewIndex(views [][]redis.ClusterNode) int {
	best, bestLive := -1, -1
	for i, v := range views {
		if v == nil {
			continue
		}
		if live := (clusterView{members: v}).liveMembers(); live > bestLive {
			best, bestLive = i, live
		}
	}
	return best
}

// UnservedSlotOwners reads the CLUSTER NODES of every member and returns the entries that own slots and either are
// not one of the members (by node ID) or are flagged failing (`fail`, `fail?`) or without address (`noaddr`) in some
// view, one per node ID. It fails when a member cannot be read: the view that is missing may be the one that lists
// such an owner.
//
// `cluster_state:ok` does not tell this. A node that has just gone away (a pod being deleted) is not even `fail?`
// until cluster-node-timeout passes, so its slots still count as served, and Redis never marks a node without an
// address as failing. An operation that ends on `cluster_state:ok` alone can therefore end with slots on a node
// whose pod will not come back (redkey-robin#144).
func UnservedSlotOwners(ctx context.Context, members []*redis.Node) ([]redis.ClusterNode, error) {
	views := make([][]redis.ClusterNode, 0, len(members))
	for _, n := range members {
		readCtx, cancel := context.WithTimeout(ctx, membershipPeerOpTimeout)
		view, err := n.Client().GetClusterNodes(readCtx)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("reading the cluster view of %s: %w", n.Name, err)
		}
		views = append(views, view)
	}
	return unservedSlotOwners(views, members), nil
}

// unservedSlotOwners is UnservedSlotOwners over views that have already been read.
func unservedSlotOwners(views [][]redis.ClusterNode, members []*redis.Node) []redis.ClusterNode {
	memberIDs := make(map[string]struct{}, len(members))
	for _, n := range members {
		memberIDs[n.ID] = struct{}{}
	}
	var owners []redis.ClusterNode
	seen := make(map[string]struct{})
	for _, view := range views {
		for _, cn := range view {
			if cn.ID == "" || !redis.OwnsSlots(cn.Slots) || !hasAnyFlag(cn.Flags, "master") {
				continue
			}
			if _, done := seen[cn.ID]; done {
				continue
			}
			_, member := memberIDs[cn.ID]
			if member && !hasAnyFlag(cn.Flags, "fail", "fail?", "noaddr") {
				continue
			}
			seen[cn.ID] = struct{}{}
			owners = append(owners, cn)
		}
	}
	return owners
}

// hasAnyFlag reports whether the comma-separated CLUSTER NODES flags contain any of the given flags.
func hasAnyFlag(flags string, want ...string) bool {
	for _, f := range strings.Split(flags, ",") {
		if slices.Contains(want, f) {
			return true
		}
	}
	return false
}

// referenceView reads the CLUSTER NODES of every node and returns the most complete one, so cluster
// membership and the node to issue cluster-wide commands from come from the live topology instead
// of from the first node (ordinal 0), which may be an empty pod that has not rejoined. Nodes that
// cannot be queried are skipped; it fails only when none can.
func referenceView(ctx context.Context, nodes []*redis.Node) (clusterView, error) {
	var views []clusterView
	var lastErr error
	for _, n := range nodes {
		members, err := n.Client().GetClusterNodes(ctx)
		if err != nil {
			lastErr = err
			continue
		}
		views = append(views, clusterView{node: n, members: members})
	}
	best, ok := bestClusterView(views)
	if !ok {
		return clusterView{}, fmt.Errorf("getting the cluster view of any node: %w", lastErr)
	}
	return best, nil
}
