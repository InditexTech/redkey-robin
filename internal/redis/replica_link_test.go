// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package redis

import "testing"

func TestParseReplicaLink(t *testing.T) {
	info := "# Replication\r\nrole:slave\r\nmaster_host:10.244.0.11\r\nmaster_port:6379\r\n" +
		"master_link_status:down\r\nmaster_sync_in_progress:0\r\nslave_repl_offset:0\r\n"
	got := ParseReplicaLink(info)
	want := ReplicaLink{Replica: true, MasterHost: "10.244.0.11", MasterPort: 6379}
	if got != want {
		t.Fatalf("ParseReplicaLink = %+v, want %+v", got, want)
	}

	synced := ParseReplicaLink("role:slave\r\nmaster_host:h\r\nmaster_port:6380\r\nmaster_link_status:up\r\nmaster_sync_in_progress:1\r\n")
	if !synced.LinkUp || !synced.Syncing || synced.MasterPort != 6380 {
		t.Fatalf("unexpected link %+v", synced)
	}

	if primary := ParseReplicaLink("role:master\r\nconnected_slaves:1\r\n"); primary.Replica {
		t.Fatalf("a primary must not be a replica: %+v", primary)
	}
}

func TestReplicaLinkFollowsAddress(t *testing.T) {
	cases := []struct {
		name string
		link ReplicaLink
		host string
		port int
		want bool
	}{
		{"same address", ReplicaLink{MasterHost: "10.0.0.2", MasterPort: 6379}, "10.0.0.2", 6379, true},
		{"the primary changed IP", ReplicaLink{MasterHost: "10.0.0.2", MasterPort: 6379}, "10.0.0.9", 6379, false},
		{"the primary changed port", ReplicaLink{MasterHost: "127.0.0.1", MasterPort: 7001}, "127.0.0.1", 7002, false},
		{"unknown host in the link", ReplicaLink{}, "10.0.0.9", 6379, true},
		{"unknown host of the primary", ReplicaLink{MasterHost: "10.0.0.2", MasterPort: 6379}, "", 0, true},
		{"unknown port of the primary", ReplicaLink{MasterHost: "10.0.0.2", MasterPort: 6379}, "10.0.0.2", 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.link.FollowsAddress(tc.host, tc.port); got != tc.want {
				t.Fatalf("FollowsAddress(%q, %d) = %t, want %t", tc.host, tc.port, got, tc.want)
			}
		})
	}
}

func TestNodeAddress(t *testing.T) {
	cases := map[string]struct {
		host string
		port int
	}{
		"10.244.0.46:6379@16379":         {"10.244.0.46", 6379},
		"10.244.0.46:6379@16379,redis-4": {"10.244.0.46", 6379},
		"10.244.0.46:6379":               {"10.244.0.46", 6379},
		":6379@16379":                    {"", 6379},
		"10.244.0.46":                    {"10.244.0.46", 0},
	}
	for addr, want := range cases {
		host, port := NodeAddress(addr)
		if host != want.host || port != want.port {
			t.Errorf("NodeAddress(%q) = %q, %d; want %q, %d", addr, host, port, want.host, want.port)
		}
	}
}

func TestAOFPending(t *testing.T) {
	cases := []struct {
		name string
		info string
		want bool
	}{
		{"AOF disabled", "aof_enabled:0\r\naof_rewrite_in_progress:1\r\naof_last_bgrewrite_status:err\r\n", false},
		{"AOF written", "aof_enabled:1\r\naof_rewrite_in_progress:0\r\naof_rewrite_scheduled:0\r\naof_last_bgrewrite_status:ok\r\n", false},
		{"rewrite after a full sync", "aof_enabled:1\r\naof_rewrite_in_progress:1\r\naof_rewrite_scheduled:0\r\naof_last_bgrewrite_status:ok\r\n", true},
		{"rewrite scheduled", "aof_enabled:1\r\naof_rewrite_in_progress:0\r\naof_rewrite_scheduled:1\r\naof_last_bgrewrite_status:ok\r\n", true},
		{"last rewrite failed", "aof_enabled:1\r\naof_rewrite_in_progress:0\r\naof_rewrite_scheduled:0\r\naof_last_bgrewrite_status:err\r\n", true},
	}
	for _, tc := range cases {
		if got := aofPending(ParseInfoAll(tc.info)); got != tc.want {
			t.Errorf("%s: aofPending = %v, want %v", tc.name, got, tc.want)
		}
	}
}
