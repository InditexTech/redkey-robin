// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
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
