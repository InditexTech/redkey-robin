// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"errors"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// takeoverOutcome is what promoteReplicaOfDeadMaster could do about a dead primary.
type takeoverOutcome int

const (
	// takeoverNone: no replica holds a copy of the shard, so there is nothing to promote.
	takeoverNone takeoverOutcome = iota
	// takeoverPromoted: a replica was promoted.
	takeoverPromoted
	// takeoverUnverified: a replica that may hold the copy did not say, or did not accept the takeover.
	takeoverUnverified
	// takeoverAlready: another node owns the slots of the primary now, so there is nothing to do about them.
	takeoverAlready
)

// takeoverDeferral is how long an ephemeral cluster keeps a dead primary that owns slots while a replica of it may hold
// its data and does not say. The liveness probe restarts a Redis that hangs after about a minute, and Robin replaces its
// pod, which ends the wait before the limit: it is for the node that never answers, for instance one that is cut off.
const takeoverDeferral = 3 * time.Minute

// takeoverDeferrals remembers since when each dead primary is kept for a replica that does not say what it holds. It is
// lost when Robin restarts, and the wait starts again.
type takeoverDeferrals struct {
	mu    sync.Mutex
	waits map[string]takeoverWait
}

type takeoverWait struct{ since, last time.Time }

// keep reports whether the primary is still to be kept at now. The wait starts the first time that it is asked for, and
// again when nothing asked for it in takeoverDeferral: that was another failure of the same node.
func (d *takeoverDeferrals) keep(id string, now time.Time) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for other, w := range d.waits {
		if now.Sub(w.last) >= takeoverDeferral {
			delete(d.waits, other)
		}
	}
	if d.waits == nil {
		d.waits = map[string]takeoverWait{}
	}
	w, waiting := d.waits[id]
	if !waiting {
		w.since = now
	}
	w.last = now
	d.waits[id] = w
	return now.Sub(w.since) < takeoverDeferral
}

// processGone reports whether err says that nothing listens at the address of a node: its process ended. An ephemeral
// node that ended holds nothing. A node that does not answer in time may be hung, busy or cut off, with its data.
func processGone(err error) bool { return errors.Is(err, syscall.ECONNREFUSED) }

// followsDeadOwner reports whether the entry is a replica of a primary that owns slots and is not there to serve them.
func followsDeadOwner(cn redis.ClusterNode, topology []redis.ClusterNode, expectedIPs map[string]struct{}) bool {
	if !strings.Contains(cn.Flags, "slave") {
		return false
	}
	for _, p := range topology {
		if p.ID == cn.Primary {
			_, live := expectedIPs[p.IP]
			return redis.OwnsSlots(p.Slots) && (!live || isConfirmedFail(p.Flags))
		}
	}
	return false
}

// keepFailingNode reports whether an entry that is flagged as failing, at the address of a live pod, must not be
// forgotten.
//
// When the node answers with the ID of the entry the pod was not recreated: it is cut off from the other nodes (a network
// partition), not gone, and it keeps its data. Forgetting it would take it out of the cluster view of its peers, and if
// its primary were lost before it is met again nothing would say it is the replica of that primary; a failing slot owner
// would have its slots re-covered and its data discarded. Redis clears the flag when the partition ends.
//
// When it does not answer in time and it is the replica of a dead slot owner of an ephemeral cluster, it may hold the only
// copy of the shard, and it is kept with its primary for up to takeoverDeferral (redkey-robin#237).
func (hr *HealthReconciler) keepFailingNode(
	ctx context.Context, cn redis.ClusterNode, topology []redis.ClusterNode, expectedIPs map[string]struct{},
	password string, ephemeral bool,
) bool {
	same, err := hr.askEntry(ctx, cn, password)
	if same {
		hr.logger.Info("Not forgetting a failing node that still answers with its own ID",
			"nodeID", cn.ID, "nodeIP", cn.IP, "nodeFlags", cn.Flags)
		return true
	}
	if !ephemeral || err == nil || processGone(err) || !followsDeadOwner(cn, topology, expectedIPs) ||
		!hr.deferrals.keep(cn.Primary, time.Now()) {
		return false
	}
	hr.logger.Info("Not forgetting yet a replica of a dead primary that does not answer",
		"nodeID", cn.ID, "nodeIP", cn.IP, "primaryID", cn.Primary, "error", err)
	return true
}

// keepDeadOwner reports whether the entry of a dead slot owner, of which no replica was promoted, must not be forgotten.
//
// On a persistent cluster it never is: the node keeps its identity and will reclaim its slots on rejoin. Forgetting it and
// reassigning them now would strand its on-disk data.
//
// On an ephemeral cluster it is kept for a while when a replica did not say what it holds. Forgetting it points that
// replica at another primary, which replaces its data, and covers the slots again empty (redkey-robin#237).
func (hr *HealthReconciler) keepDeadOwner(cn redis.ClusterNode, outcome takeoverOutcome, ephemeral bool) bool {
	if !ephemeral {
		hr.logger.Info("Skipping forget of slot-owning stale node on persistent cluster (no replica to promote)",
			"nodeID", cn.ID, "nodeIP", cn.IP, "nodeFlags", cn.Flags, "slots", cn.Slots)
		return true
	}
	if outcome != takeoverUnverified {
		return false
	}
	keep := hr.deferrals.keep(cn.ID, time.Now())
	msg := "Not forgetting yet a dead primary whose replica may hold the only copy of its slots"
	if !keep {
		msg = "No replica of a dead primary said what it holds in time, giving its data up for lost"
	}
	hr.logger.Warn(msg, "nodeID", cn.ID, "nodeIP", cn.IP, "slots", cn.Slots, "limit", takeoverDeferral)
	return keep
}

// keepStaleNode reports whether a stale entry must not be taken over or forgotten: a failing node at the address of a
// live pod (keepFailingNode), or a slot owner whose pod is not among the serving ones and that still answers with its
// ID. Such a pod may be terminating while its preStop hook hands the shard over, and taking the shard over as well
// leaves the replica that the hook chose with a split role (redkey-robin#256). Once it stops answering, its entry is
// handled as any other stale one.
func (hr *HealthReconciler) keepStaleNode(
	ctx context.Context, cn redis.ClusterNode, failing bool, topology []redis.ClusterNode,
	expectedIPs map[string]struct{}, password string, ephemeral bool,
) bool {
	if failing {
		return hr.keepFailingNode(ctx, cn, topology, expectedIPs, password, ephemeral)
	}
	if cn.IP == "" || !redis.OwnsSlots(cn.Slots) || !hr.answersAsEntry(ctx, cn, password) {
		return false
	}
	hr.logger.Info("Not taking over a primary whose pod is not serving while it still answers",
		"nodeID", cn.ID, "nodeIP", cn.IP, "slots", cn.Slots)
	return true
}

// askEntry reports whether the node at the address of a cluster entry answers with the ID of the entry, and the error
// of asking it.
func (hr *HealthReconciler) askEntry(ctx context.Context, cn redis.ClusterNode, password string) (bool, error) {
	opCtx, cancel := context.WithTimeout(ctx, membershipPeerOpTimeout)
	defer cancel()
	client := hr.clientFactory(clientAddress(cn), password)
	defer func() { _ = client.Close() }()
	id, err := client.ClusterMyID(opCtx)
	return err == nil && id == cn.ID, err
}

// replicaStateOf reads the replication state of the node of a cluster entry, bounded by membershipPeerOpTimeout.
func (hr *HealthReconciler) replicaStateOf(
	ctx context.Context, cn redis.ClusterNode, password string,
) (redis.ReplicaState, error) {
	opCtx, cancel := context.WithTimeout(ctx, membershipPeerOpTimeout)
	defer cancel()
	client := hr.clientFactory(clientAddress(cn), password)
	defer func() { _ = client.Close() }()
	return client.ReplicaState(opCtx)
}

// takeShardOver promotes a replica of a dead slot owner (promoteReplicaOfDeadMaster), unless another node has taken its
// slots since the views were read. Redis elects a replica on its own meanwhile, and asking the dead node whether it
// still answers takes seconds: the elected replica is no replica any more, so it was discarded as one without a copy and
// the shard given up for lost, and another replica of the shard could be promoted over the new primary
// (redkey-robin#260). It is asked again when no replica was promoted, because that takes time too. nodes are the ones
// that answered.
func (hr *HealthReconciler) takeShardOver(
	ctx context.Context, nodes []health.Node, cn redis.ClusterNode, topology []redis.ClusterNode,
	expectedIPs map[string]struct{}, password string,
) takeoverOutcome {
	if hr.takenOver(ctx, nodes, cn, password) {
		return takeoverAlready
	}
	outcome := hr.promoteReplicaOfDeadMaster(ctx, topology, expectedIPs, password, cn.ID)
	if outcome != takeoverPromoted && hr.takenOver(ctx, nodes, cn, password) {
		return takeoverAlready
	}
	return outcome
}

// takenOver reports whether every slot of a dead owner belongs to other nodes now: each node is asked for the slots
// that it owns itself, and it counts with a higher config epoch than the dead one, which is what makes the others
// accept it as the owner.
func (hr *HealthReconciler) takenOver(ctx context.Context, nodes []health.Node, dead redis.ClusterNode, password string) bool {
	views, _ := hr.readNodeViews(ctx, nodes, password)
	owned := map[int]struct{}{}
	owners := make([]string, 0, len(views))
	for _, view := range views {
		for _, cn := range view {
			if !strings.Contains(cn.Flags, "myself") || !strings.Contains(cn.Flags, "master") ||
				cn.ID == dead.ID || cn.Epoch <= dead.Epoch {
				continue
			}
			owners = append(owners, cn.ID)
			for _, r := range redis.OwnedSlotRanges(cn.Slots) {
				for s := r.Start; s <= r.End; s++ {
					owned[s] = struct{}{}
				}
			}
		}
	}
	for _, r := range redis.OwnedSlotRanges(dead.Slots) {
		for s := r.Start; s <= r.End; s++ {
			if _, ok := owned[s]; !ok {
				return false
			}
		}
	}
	hr.logger.Info("The slots of a dead primary have been taken over already",
		"nodeID", dead.ID, "nodeIP", dead.IP, "slots", dead.Slots, "newerPrimaries", owners)
	return true
}

// answering returns the nodes whose view was read.
func answering(nodes []health.Node, views [][]redis.ClusterNode) []health.Node {
	out := make([]health.Node, 0, len(nodes))
	for i, n := range nodes {
		if views[i] != nil {
			out = append(out, n)
		}
	}
	return out
}
