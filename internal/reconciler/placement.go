// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// conditionNodePlacement is True while the loss of one Kubernetes node takes neither every copy of a shard nor the
// majority of the primaries. The redkey-operator mirrors it onto the Redkey.
const conditionNodePlacement = "NodePlacement"

// maxReportedPlacements is how many problems the NodePlacement message names; it says how many more there are.
const maxReportedPlacements = 3

// placements is where each Redis pod runs, by pod IP. A pod that is not in it has no known node, and no preference
// applies to it.
type placements map[string]kubernetes.PodPlacement

// apart reports whether the Redis at the two addresses can be on different nodes: true unless both run on the same one.
func (p placements) apart(a, b string) bool {
	x, okX := p[extractIP(a)]
	y, okY := p[extractIP(b)]
	return !okX || !okY || x.Node != y.Node
}

// matchApart pairs each replica with one of the slots (a replica that a primary misses), at most limit of them, with as
// many pairs as possible on different nodes. The earlier replicas are paired first and keep a slot once they have one.
// Those that cannot be on another node take the free slots in order. It returns the slot of each replica, or -1.
// A greedy choice is not enough: with replicas and primaries on three nodes it can leave the last one only its own.
func matchApart(replicas, slots, limit int, apart func(replica, slot int) bool) []int {
	owner := make([]int, slots)
	for i := range owner {
		owner[i] = -1
	}
	var augment func(r int, seen []bool) bool
	augment = func(r int, seen []bool) bool {
		for s := range owner {
			if owner[s] < 0 && apart(r, s) {
				owner[s] = r
				return true
			}
		}
		for s := range owner {
			if owner[s] >= 0 && !seen[s] && apart(r, s) {
				seen[s] = true
				if augment(owner[s], seen) {
					owner[s] = r
					return true
				}
			}
		}
		return false
	}

	matched := 0
	for r := 0; r < replicas && matched < limit; r++ {
		if augment(r, make([]bool, slots)) {
			matched++
		}
	}
	slotOf := make([]int, replicas)
	for r := range slotOf {
		slotOf[r] = -1
	}
	for s, r := range owner {
		if r >= 0 {
			slotOf[r] = s
		}
	}
	for r := 0; r < replicas && matched < limit; r++ {
		if slotOf[r] >= 0 {
			continue
		}
		if s := slices.Index(owner, -1); s >= 0 {
			owner[s], slotOf[r] = r, s
			matched++
		}
	}
	return slotOf
}

// sharedNodeFirst returns the replicas with the ones on the node of their primary first, so that they are the ones
// given up. primaryAddrs has the address of each primary by node ID.
func (p placements) sharedNodeFirst(replicas []replicaInfo, primaryAddrs map[string]string) []replicaInfo {
	shared := make([]bool, len(replicas))
	for i, r := range replicas {
		shared[i] = !p.apart(r.addr, primaryAddrs[r.primaryID])
	}
	return partition(replicas, shared)
}

// placementProblems describes, for a cluster with replicas, the shards whose copies are all on one node and the nodes
// that hold so many primaries that the ones left would not be a majority, which could then not elect any replica.
func (p placements) placementProblems(nodes []redis.ClusterNode) []string {
	replicas := map[string][]redis.ClusterNode{}
	var primaries []redis.ClusterNode
	for _, n := range nodes {
		switch {
		case strings.Contains(n.Flags, "slave"):
			replicas[n.Primary] = append(replicas[n.Primary], n)
		case strings.Contains(n.Flags, "master") && ownsSlots(n.Slots):
			primaries = append(primaries, n)
		}
	}

	var problems []string
	byNode := map[string]int{}
	for _, primary := range primaries {
		at, ok := p[primary.IP]
		if !ok {
			continue
		}
		byNode[at.Node]++
		copies := []string{at.Pod}
		for _, r := range replicas[primary.ID] {
			if other, ok := p[r.IP]; ok && other.Node == at.Node {
				copies = append(copies, other.Pod)
			}
		}
		if n := len(replicas[primary.ID]); n > 0 && len(copies) == n+1 {
			slices.Sort(copies[1:])
			problems = append(problems, fmt.Sprintf("every copy of the shard of %s is on node %s (%s)",
				at.Pod, at.Node, strings.Join(copies, ", ")))
		}
	}
	for node, n := range byNode {
		if 2*(len(primaries)-n) <= len(primaries) {
			problems = append(problems, fmt.Sprintf("node %s holds %d of the %d primaries: without it there is no "+
				"majority to elect a replica", node, n, len(primaries)))
		}
	}
	slices.Sort(problems)
	return problems
}

func ownsSlots(slots string) bool {
	return slices.ContainsFunc(strings.Fields(slots), func(f string) bool { return !strings.HasPrefix(f, "[") })
}

// setPlacementCondition sets NodePlacement on the config and returns its message when it has a problem that it did
// not report before. A cluster without replicas has no condition, and without the nodes of the pods it is left as it is.
func setPlacementCondition(config *redisv1.RedkeyConfig, nodes []redis.ClusterNode, p placements) string {
	if config.Spec.ReplicasPerPrimary == 0 {
		meta.RemoveStatusCondition(&config.Status.Conditions, conditionNodePlacement)
		return ""
	}
	if len(p) == 0 {
		return ""
	}
	problems := p.placementProblems(nodes)
	if len(problems) == 0 {
		setHealthCondition(config, conditionNodePlacement, true, "SpreadAcrossNodes", "", "")
		return ""
	}
	if extra := len(problems) - maxReportedPlacements; extra > 0 {
		problems = append(problems[:maxReportedPlacements], fmt.Sprintf("%d more", extra))
	}
	message := strings.Join(problems, "; ")
	previous := meta.FindStatusCondition(config.Status.Conditions, conditionNodePlacement)
	changed := previous == nil || previous.Status != metav1.ConditionFalse || previous.Message != message
	setHealthCondition(config, conditionNodePlacement, false, "", "SharedNodes", message)
	if changed {
		return message
	}
	return ""
}
