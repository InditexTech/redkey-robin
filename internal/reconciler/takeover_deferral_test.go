// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// hungAddr is the address of a node that accepts connections and never answers, like a Redis that is stopped.
func hungAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().String()
}

func goneAddr(t *testing.T) string {
	t.Helper()
	n := startStubNode(t, "gone")
	addr := n.addr()
	_ = n.ln.Close()
	return addr
}

// healDeadOwner runs membership healing, on an ephemeral cluster, from a seed that lists victimNodeID as a dead primary
// that owns slots, with a replica that has the given flags at replicaAddr. waited is how long the primary has been kept
// already. It returns the IDs that the seed was told to forget.
func healDeadOwner(t *testing.T, replicaFlags, replicaAddr string, waited time.Duration) []string {
	t.Helper()
	original := redis.ExportNewRedisCLICommand()
	redis.SetNewRedisCLICommand(func(ctx context.Context, _ []string, env map[string]string) *redis.RedisCLICommand {
		return redis.NewCLICommandExported(ctx, "true", nil, env)
	})
	t.Cleanup(func() { redis.SetNewRedisCLICommand(original) })

	seed := startStubNode(t, seedNodeID)
	entryOf := func(id, addr, flags, primary, rest string) string {
		_, port, _ := net.SplitHostPort(addr)
		return fmt.Sprintf("%s %s@1%s %s %s 0 0 1 %s", id, addr, port, flags, primary, rest)
	}
	seed.nodes = strings.Join([]string{
		entryOf(seedNodeID, seed.addr(), "myself,master", "-", "connected 5461-16383"),
		entryOf(replicaNodeID, replicaAddr, replicaFlags, victimNodeID, "connected"),
		entryOf(victimNodeID, goneAddr(t), "master,fail", "-", "disconnected 0-5460"),
	}, "\n") + "\n"
	hr := newMembershipHealer()
	if waited > 0 {
		now := time.Now()
		hr.deferrals.waits = map[string]takeoverWait{victimNodeID: {since: now.Add(-waited), last: now}}
	}
	if _, err := hr.HealMembership(context.Background(),
		[]health.Node{{Name: "seed", Addr: seed.addr()}}, "", false, true); err != nil {
		t.Fatal(err)
	}
	return seed.forgotten()
}

// A dead primary of an ephemeral cluster was forgotten when its replica did not say what it held, and the replica was
// then pointed at another primary, which replaced the only copy of the shard (redkey-robin#237).
func TestHealMembershipKeepsADeadPrimaryWhoseReplicaMayHoldItsData(t *testing.T) {
	t.Run("the replica does not answer", func(t *testing.T) {
		if got := healDeadOwner(t, "slave", hungAddr(t), 0); len(got) != 0 {
			t.Errorf("forgot %v, want none", got)
		}
	})
	t.Run("the replica does not answer and its peers flag it", func(t *testing.T) {
		if got := healDeadOwner(t, "slave,fail", hungAddr(t), 0); len(got) != 0 {
			t.Errorf("forgot %v, want none: neither the primary nor the replica", got)
		}
	})
	t.Run("the takeover fails", func(t *testing.T) {
		replica := startStubNode(t, replicaNodeID)
		replica.info = orphanReplicaInfo(100, 5, deadShardReplID)
		replica.failoverReply = "-ERR no"
		if got := healDeadOwner(t, "slave", replica.addr(), 0); len(got) != 0 {
			t.Errorf("forgot %v, want none", got)
		}
	})
}

func TestHealMembershipGivesUpADeadPrimaryWithNoCopyLeft(t *testing.T) {
	t.Run("the process of the replica ended", func(t *testing.T) {
		if got := healDeadOwner(t, "slave", goneAddr(t), 0); !slices.Contains(got, victimNodeID) {
			t.Errorf("forgot %v, want the primary: an ephemeral node that ended holds nothing", got)
		}
	})
	t.Run("the replica never copied the shard", func(t *testing.T) {
		replica := startStubNode(t, replicaNodeID)
		replica.info = loadingInfo
		if got := healDeadOwner(t, "slave", replica.addr(), 0); !slices.Contains(got, victimNodeID) {
			t.Errorf("forgot %v, want the primary", got)
		}
	})
	t.Run("the limit passed", func(t *testing.T) {
		got := healDeadOwner(t, "slave,fail", hungAddr(t), takeoverDeferral+time.Second)
		if !slices.Contains(got, victimNodeID) || !slices.Contains(got, replicaNodeID) {
			t.Errorf("forgot %v, want the primary and the replica that never answered", got)
		}
	})
}

func TestTakeoverDeferrals(t *testing.T) {
	var d takeoverDeferrals
	start := time.Now()
	at := func(after time.Duration) bool { return d.keep("p", start.Add(after)) }

	if !at(0) || !at(time.Minute) || !at(2*time.Minute) {
		t.Error("the primary must be kept until the limit")
	}
	if at(takeoverDeferral) || at(takeoverDeferral+time.Minute) {
		t.Error("the primary must be given up after the limit, however often it is asked for")
	}
	if !at(3 * takeoverDeferral) {
		t.Error("a later failure of the same node is another wait")
	}
}
