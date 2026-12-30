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

// A terminating pod is not a serving one while its preStop hook hands the shard over: taking it over too leaves the
// replica that the hook chose with a split role (redkey-robin#256). The entry lists it as localhost and the pods as
// 127.0.0.1, so no serving pod has its address.
func TestHealMembershipLeavesASlotOwnerThatIsNotServingButStillAnswers(t *testing.T) {
	seed := startStubNode(t, seedNodeID)
	owner := startStubNode(t, victimNodeID)
	replica := startStubNode(t, replicaNodeID)
	seed.nodes = strings.Join([]string{
		fmt.Sprintf("%s %s@1%d myself,master - 0 0 1 connected 5461-16383", seedNodeID, seed.addr(), seed.port()),
		fmt.Sprintf("%s localhost:%d@1%d master - 0 0 2 connected 0-5460", victimNodeID, owner.port(), owner.port()),
		fmt.Sprintf("%s %s@1%d slave %s 0 0 2 connected", replicaNodeID, replica.addr(), replica.port(), victimNodeID),
	}, "\n") + "\n"
	replica.nodes = fmt.Sprintf("%s %s@1%d myself,slave %s 0 0 2 connected\n",
		replicaNodeID, replica.addr(), replica.port(), victimNodeID)

	if _, err := newMembershipHealer().HealMembership(context.Background(), []health.Node{
		{Name: "seed", Addr: seed.addr()}, {Name: "replica", Addr: replica.addr()},
	}, "", false, true); err != nil {
		t.Fatal(err)
	}

	if replica.received("INFO REPLICATION") || replica.received("CLUSTER FAILOVER") {
		t.Fatal("the replica of a primary that still answers was looked at for a takeover")
	}
	if got := forgottenAnywhere(seed, owner, replica); len(got) != 0 {
		t.Fatalf("a primary that still answers was forgotten: %v", got)
	}
}

// A node with a split role whose link is down may hold the only copy of its data: it is reset once every slot is
// served.
func TestHealMembershipResetsASplitRoleNodeOnlyWhenItsDataIsNotNeeded(t *testing.T) {
	for name, tc := range map[string]struct {
		link       string
		otherSlots string
		reset      bool
	}{
		"link up":                      {link: "up", otherSlots: "0-5460", reset: true},
		"link down, slots unserved":    {link: "down", otherSlots: "0-5460", reset: false},
		"link down, every slot served": {link: "down", otherSlots: "0-16383", reset: true},
	} {
		t.Run(name, func(t *testing.T) {
			split := startStubNode(t, victimNodeID)
			split.info = "role:slave\r\nmaster_host:10.0.0.1\r\nmaster_port:6379\r\nmaster_link_status:" + tc.link + "\r\n"
			split.nodes = strings.Join([]string{
				fmt.Sprintf("%s %s@1%d myself,master - 0 0 1 connected", victimNodeID, split.addr(), split.port()),
				fmt.Sprintf("%s 10.0.0.2:6379@16379 master - 0 0 2 connected %s", otherNodeID, tc.otherSlots),
			}, "\n") + "\n"

			if _, err := newMembershipHealer().HealMembership(context.Background(), []health.Node{
				{Name: "split", Addr: split.addr()},
			}, "", false, false); err != nil {
				t.Fatal(err)
			}

			if got := split.received("CONFIG GET"); got != tc.reset {
				t.Errorf("reset attempted = %t, want %t", got, tc.reset)
			}
		})
	}
}
