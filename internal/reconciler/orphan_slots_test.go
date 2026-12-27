// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"reflect"
	"testing"

	"github.com/inditextech/redkey-robin/internal/redis"
)

func TestUncoveredSlotGroups(t *testing.T) {
	view := []redis.ClusterNode{
		{ID: "a", Flags: "myself,master", Slots: "10-19 [12->-b]"},
		{ID: "b", Flags: "master", Slots: "7"},
	}
	// The second lost primary owned 0-6 and 8 (slot 7 is owned by b now), the first 100-102, with a migration
	// marker that is not a slot.
	groups := uncoveredSlotGroups(view, []orphanSlots{{id: "x", slots: "100-102 [9-<-x]"}, {id: "y", slots: "0-6 8"}})
	want := []slotGroup{{id: "y", slots: []int{0, 1, 2, 3, 4, 5, 6, 8}}, {id: "x", slots: []int{100, 101, 102}}}
	if !reflect.DeepEqual(groups, want) {
		t.Fatalf("uncoveredSlotGroups = %v, want %v (the groups go in slot order)", groups, want)
	}
	if got := uncoveredSlotGroups(view, []orphanSlots{{id: "z", slots: "10-12"}, {id: "w", slots: "7"}}); len(got) != 0 {
		t.Fatalf("slots that other nodes own are not orphans, got %v", got)
	}
}

func TestPickTarget(t *testing.T) {
	targets := []redis.ClusterNode{{ID: "a", IP: "10.0.0.1"}, {ID: "b", IP: "10.0.0.2"}, {ID: "c", IP: "10.0.0.3"}}
	ordinals := map[string]int{"10.0.0.1": 1, "10.0.0.2": 2, "10.0.0.3": 3}

	if got := pickTarget(targets, ordinals, map[string]bool{}, 0, 3); got.ID != "c" {
		t.Errorf("the pod where the lost node was seen must take its slots, got %s", got.ID)
	}
	if got := pickTarget(targets, ordinals, map[string]bool{"c": true}, 0, 3); got.ID != "a" {
		t.Errorf("when that pod is taken the lowest free ordinal goes next, got %s", got.ID)
	}
	if got := pickTarget(targets, ordinals, map[string]bool{}, 0, -1); got.ID != "a" {
		t.Errorf("without a known ordinal the lowest one goes first, got %s", got.ID)
	}
	if got := pickTarget(targets, ordinals, map[string]bool{"a": true, "b": true, "c": true}, 4, -1); got.ID != "b" {
		t.Errorf("when every pod took a group they are shared out in turn, got %s", got.ID)
	}
}

func TestEmptyPrimaries(t *testing.T) {
	live := map[string]struct{}{"10.0.0.1": {}, "10.0.0.2": {}, "10.0.0.3": {}, "10.0.0.4": {}, "10.0.0.5": {}, "10.0.0.6": {}}
	view := []redis.ClusterNode{
		{ID: "empty", IP: "10.0.0.1", Flags: "master", State: "connected"},
		{ID: "owner", IP: "10.0.0.2", Flags: "master", State: "connected", Slots: "0-100"},
		{ID: "replica", IP: "10.0.0.3", Flags: "slave", State: "connected"},
		{ID: "failing", IP: "10.0.0.4", Flags: "master,fail?", State: "connected"},
		{ID: "handshake", IP: "10.0.0.5", Flags: "master,handshake", State: "disconnected"},
		{ID: "importing", IP: "10.0.0.6", Flags: "master", State: "connected", Slots: "[9-<-x]"},
		{ID: "gone", IP: "10.0.0.9", Flags: "master", State: "connected"},
		{ID: "noaddr", Flags: "master,noaddr", State: "connected"},
		{ID: "kept-from-failover", IP: "10.0.0.7", Flags: "master,nofailover", State: "connected"},
	}
	live["10.0.0.7"] = struct{}{}
	got := emptyPrimaries(view, live)
	ids := make([]string, 0, len(got))
	for _, cn := range got {
		ids = append(ids, cn.ID)
	}
	if want := []string{"empty", "kept-from-failover"}; !reflect.DeepEqual(ids, want) {
		t.Fatalf("emptyPrimaries = %v, want %v: only a live connected primary with no slots and no open slot qualifies, "+
			"and `nofailover` is not a failure (redkey-robin#233)", ids, want)
	}
}
