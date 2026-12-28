// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/inditextech/redkey-robin/internal/health"
)

const (
	foreignReplicaNodeID = "5555555555555555555555555555555555555555"
	drainedNodeID        = "6666666666666666666666666666666666666666"

	// The replication IDs of the data of the shard that dies and of another shard.
	deadShardReplID  = "d00d00d00d00d00d00d00d00d00d00d00d00d00d"
	otherShardReplID = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"
	otherShardOldID  = "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2"
	// drainedShardReplID is the stream of a drained primary that has no slots left, and freshReplID the one of a node
	// that was reset.
	drainedShardReplID = "c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3"
	freshReplID        = "e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4"
	noPreviousReplID   = "0000000000000000000000000000000000000000"
)

// primaryInfo is the INFO replication of the primary of the other shard, with the previous replication ID that it
// still holds.
func primaryInfo(replID2 string) string {
	return fmt.Sprintf("# Replication\r\nrole:master\r\nmaster_replid:%s\r\nmaster_replid2:%s\r\nmaster_repl_offset:100\r\n",
		otherShardReplID, replID2)
}

// orphanReplicaInfo is the INFO replication of a replica whose primary is down, that was connected to its primary until
// downSince seconds ago and holds the data stream of replID.
func orphanReplicaInfo(offset int64, downSince int, replID string) string {
	return fmt.Sprintf("# Replication\r\nrole:slave\r\nmaster_link_status:down\r\nmaster_sync_in_progress:0\r\n"+
		"slave_repl_offset:%d\r\nmaster_link_down_since_seconds:%d\r\nmaster_replid:%s\r\nmaster_replid2:%s\r\n",
		offset, downSince, replID, noPreviousReplID)
}

// takeoverFixture is a cluster of two shards seen from the seed, the primary of the second shard (the dead one)
// being gone, with the given replicas of the dead primary.
type takeoverFixture struct {
	seed     *stubNode
	replicas map[string]*stubNode
	promoted bool
}

// promoteWithReplicas runs PromoteReplicasOfDeadPrimaries. The seed is the live primary of the other shard, with
// the given INFO replication (empty makes it unreadable); replicas maps a node ID to the INFO replication of one of the
// replicas of the dead primary.
func promoteWithReplicas(t *testing.T, seedInfo string, replicas map[string]string) *takeoverFixture {
	t.Helper()
	return promoteWithDrainedPrimary(t, seedInfo, "", replicas)
}

// slotlessPrimaryInfo is the INFO replication of a primary that owns no slots: a drained primary that has not been
// removed yet, or a node that was reset and holds the ID of the shard it left as its previous one.
func slotlessPrimaryInfo(replID, replID2 string) string {
	return fmt.Sprintf("# Replication\r\nrole:master\r\nmaster_replid:%s\r\nmaster_replid2:%s\r\nmaster_repl_offset:100\r\n",
		replID, replID2)
}

// promoteWithDrainedPrimary is promoteWithReplicas with one more live primary that owns no slots, which answers
// drainedInfo (none when it is empty).
func promoteWithDrainedPrimary(t *testing.T, seedInfo, drainedInfo string, replicas map[string]string) *takeoverFixture {
	t.Helper()
	gone := startStubNode(t, victimNodeID)
	goneAddr, gonePort := gone.addr(), gone.port()
	_ = gone.ln.Close()

	f := &takeoverFixture{seed: startStubNode(t, seedNodeID), replicas: map[string]*stubNode{}}
	f.seed.info = seedInfo
	lines := make([]string, 0, 3+len(replicas))
	lines = append(lines,
		fmt.Sprintf("%s %s@1%d myself,master - 0 0 1 connected 5461-16383", seedNodeID, f.seed.addr(), f.seed.port()),
		fmt.Sprintf("%s %s@1%d master,fail - 0 0 2 disconnected 0-5460", victimNodeID, goneAddr, gonePort))
	nodes := make([]health.Node, 0, 2+len(replicas))
	nodes = append(nodes, health.Node{Name: "seed", Addr: f.seed.addr()})
	if drainedInfo != "" {
		drained := startStubNode(t, drainedNodeID)
		drained.info = drainedInfo
		drained.nodes = fmt.Sprintf("%s %s@1%d myself,master - 0 0 3 connected\n", drainedNodeID, drained.addr(), drained.port())
		lines = append(lines, fmt.Sprintf("%s %s@1%d master - 0 0 3 connected", drainedNodeID, drained.addr(), drained.port()))
		nodes = append(nodes, health.Node{Name: "drained", Addr: drained.addr()})
	}
	for id, info := range replicas {
		replica := startStubNode(t, id)
		replica.info = info
		replica.nodes = fmt.Sprintf("%s %s@1%d myself,slave %s 0 0 2 connected\n", id, replica.addr(), replica.port(), victimNodeID)
		lines = append(lines, fmt.Sprintf("%s %s@1%d slave %s 0 0 2 connected", id, replica.addr(), replica.port(), victimNodeID))
		nodes = append(nodes, health.Node{Name: id, Addr: replica.addr()})
		f.replicas[id] = replica
	}
	f.seed.nodes = strings.Join(lines, "\n") + "\n"

	promoted, err := newMembershipHealer().PromoteReplicasOfDeadPrimaries(context.Background(), nodes, "")
	if err != nil {
		t.Fatal(err)
	}
	f.promoted = promoted
	return f
}

// takenOver reports whether the replica got CLUSTER FAILOVER TAKEOVER.
func (f *takeoverFixture) takenOver(id string) bool {
	for _, args := range f.replicas[id].commandsOf("CLUSTER FAILOVER") {
		if len(args) > 2 && strings.EqualFold(args[2], "TAKEOVER") {
			return true
		}
	}
	return false
}

// redkey-robin#211: a replica of another shard that was pointed at the dead primary a moment ago has been connected (to
// its former primary) and has not copied anything from the dead one. Its INFO replication looks like the one of a
// synchronized replica, and its offset, from another stream, was higher than the one of the real replica.
func TestPromoteReplicasOfDeadPrimariesSkipsAReplicaThatHoldsTheDataOfAnotherShard(t *testing.T) {
	f := promoteWithReplicas(t, primaryInfo(otherShardOldID), map[string]string{
		replicaNodeID:        orphanReplicaInfo(25037000, 9, deadShardReplID),
		foreignReplicaNodeID: orphanReplicaInfo(25037456, 2, otherShardReplID),
	})

	if !f.promoted || !f.takenOver(replicaNodeID) {
		t.Fatal("the replica that holds the data of the dead primary must be promoted")
	}
	if f.takenOver(foreignReplicaNodeID) {
		t.Fatal("a replica that holds the data of another shard was promoted")
	}
}

func TestPromoteReplicasOfDeadPrimariesSkipsAReplicaOnThePreviousStreamOfAnotherShard(t *testing.T) {
	// The primary of the other shard was promoted by a failover, so its data stream has a new ID, and the replica that
	// has not followed it yet still holds the previous one.
	f := promoteWithReplicas(t, primaryInfo(otherShardOldID), map[string]string{
		replicaNodeID:        orphanReplicaInfo(25037000, 9, deadShardReplID),
		foreignReplicaNodeID: orphanReplicaInfo(25037456, 2, otherShardOldID),
	})

	if f.takenOver(foreignReplicaNodeID) || !f.takenOver(replicaNodeID) {
		t.Fatal("only the replica that holds the data of the dead primary may be promoted")
	}
}

func TestPromoteReplicasOfDeadPrimariesPromotesNoneWhenEveryReplicaHoldsAnotherShard(t *testing.T) {
	f := promoteWithReplicas(t, primaryInfo(noPreviousReplID), map[string]string{
		foreignReplicaNodeID: orphanReplicaInfo(25037456, 2, otherShardReplID),
	})

	if f.promoted || f.takenOver(foreignReplicaNodeID) {
		t.Fatal("with no replica that holds the data of the dead primary nothing may be promoted")
	}
}

func TestPromoteReplicasOfDeadPrimariesStillPicksTheHighestOffsetOfTheShard(t *testing.T) {
	f := promoteWithReplicas(t, primaryInfo(noPreviousReplID), map[string]string{
		replicaNodeID:        orphanReplicaInfo(25037000, 9, deadShardReplID),
		foreignReplicaNodeID: orphanReplicaInfo(25037100, 9, deadShardReplID),
	})

	if !f.takenOver(foreignReplicaNodeID) || f.takenOver(replicaNodeID) {
		t.Fatal("of two replicas of the dead primary, the one with the highest offset must be promoted")
	}
}

// redkey-robin#235: a scale-down drains a primary and points its replica, which stays, at a kept primary that has no
// synced replica on a kept pod. Until its synchronization has loaded that replica holds the data of the drained primary
// (a primary that owns no slots, but is still a primary), with an offset from that stream, higher than the one of the
// real replica of the kept shard. When the kept primary dies it must not be the one that takes the shard over (run
// 52144523785's local rerun: the real replica flushed its copy and the shard was lost).
func TestPromoteReplicasOfDeadPrimariesSkipsAReplicaThatHoldsTheDataOfADrainedPrimary(t *testing.T) {
	f := promoteWithDrainedPrimary(t, primaryInfo(noPreviousReplID), slotlessPrimaryInfo(drainedShardReplID, noPreviousReplID),
		map[string]string{
			replicaNodeID:        orphanReplicaInfo(5135742, 4, deadShardReplID),
			foreignReplicaNodeID: orphanReplicaInfo(19237522, 4, drainedShardReplID),
		})

	if !f.promoted || !f.takenOver(replicaNodeID) {
		t.Fatal("the replica that holds the data of the dead primary must be promoted")
	}
	if f.takenOver(foreignReplicaNodeID) {
		t.Fatal("a replica that holds the data of a drained primary was promoted")
	}
}

// A node that was reset or recycled keeps the ID of the shard that it left as its previous one, and it owns no slots:
// only its current ID is the data of another shard, or the real replicas of the shard that it left could not take it
// over.
func TestPromoteReplicasOfDeadPrimariesIgnoresThePreviousStreamOfAPrimaryWithoutSlots(t *testing.T) {
	f := promoteWithDrainedPrimary(t, primaryInfo(noPreviousReplID), slotlessPrimaryInfo(freshReplID, deadShardReplID),
		map[string]string{
			replicaNodeID: orphanReplicaInfo(25037000, 9, deadShardReplID),
		})

	if !f.promoted || !f.takenOver(replicaNodeID) {
		t.Fatal("the replica of the dead primary must be promoted: the previous ID of a node without slots is not another shard")
	}
}

// A primary that cannot be read must not stop the takeover of a shard: the check can only miss a shard.
func TestPromoteReplicasOfDeadPrimariesDoesNotWaitForThePrimariesItCannotRead(t *testing.T) {
	f := promoteWithReplicas(t, "", map[string]string{
		replicaNodeID: orphanReplicaInfo(25037000, 9, deadShardReplID),
	})

	if !f.promoted || !f.takenOver(replicaNodeID) {
		t.Fatal("the replica of the dead primary must be promoted when the other primaries do not answer INFO")
	}
}
