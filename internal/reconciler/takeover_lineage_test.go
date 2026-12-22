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

	// The replication IDs of the data of the shard that dies and of another shard.
	deadShardReplID  = "d00d00d00d00d00d00d00d00d00d00d00d00d00d"
	otherShardReplID = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"
	otherShardOldID  = "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2"
	noPreviousReplID = "0000000000000000000000000000000000000000"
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
	gone := startStubNode(t, victimNodeID)
	goneAddr, gonePort := gone.addr(), gone.port()
	_ = gone.ln.Close()

	f := &takeoverFixture{seed: startStubNode(t, seedNodeID), replicas: map[string]*stubNode{}}
	f.seed.info = seedInfo
	lines := make([]string, 0, 2+len(replicas))
	lines = append(lines,
		fmt.Sprintf("%s %s@1%d myself,master - 0 0 1 connected 5461-16383", seedNodeID, f.seed.addr(), f.seed.port()),
		fmt.Sprintf("%s %s@1%d master,fail - 0 0 2 disconnected 0-5460", victimNodeID, goneAddr, gonePort))
	nodes := make([]health.Node, 0, 1+len(replicas))
	nodes = append(nodes, health.Node{Name: "seed", Addr: f.seed.addr()})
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

// A primary that cannot be read must not stop the takeover of a shard: the check can only miss a shard.
func TestPromoteReplicasOfDeadPrimariesDoesNotWaitForThePrimariesItCannotRead(t *testing.T) {
	f := promoteWithReplicas(t, "", map[string]string{
		replicaNodeID: orphanReplicaInfo(25037000, 9, deadShardReplID),
	})

	if !f.promoted || !f.takenOver(replicaNodeID) {
		t.Fatal("the replica of the dead primary must be promoted when the other primaries do not answer INFO")
	}
}
