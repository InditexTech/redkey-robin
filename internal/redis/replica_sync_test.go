// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package redis

import "testing"

// redkey-robin#200: the INFO replication of a replica that was just pointed at a primary that died looks like the one of
// a synchronized replica, with a higher offset, and Robin promoted it with a takeover and lost the shard.
func TestReplicaSyncState(t *testing.T) {
	cases := []struct {
		name       string
		info       string
		wantOffset int64
		wantSynced bool
	}{
		{
			name: "connected and synchronized",
			info: "# Replication\r\nrole:slave\r\nmaster_host:10.244.0.5\r\nmaster_port:6379\r\nmaster_link_status:up\r\n" +
				"master_last_io_seconds_ago:0\r\nmaster_sync_in_progress:0\r\nslave_repl_offset:1234\r\n",
			wantOffset: 1234, wantSynced: true,
		},
		{
			name: "synchronized, and its primary died",
			info: "# Replication\r\nrole:slave\r\nmaster_host:10.244.0.5\r\nmaster_port:6379\r\nmaster_link_status:down\r\n" +
				"master_last_io_seconds_ago:-1\r\nmaster_sync_in_progress:0\r\nslave_repl_offset:1234\r\n" +
				"master_link_down_since_seconds:9\r\n",
			wantOffset: 1234, wantSynced: true,
		},
		{
			name: "pointed at a primary that died, never connected to it, with the offset of its own history",
			info: "# Replication\r\nrole:slave\r\nmaster_host:10.244.0.5\r\nmaster_port:6379\r\nmaster_link_status:down\r\n" +
				"master_last_io_seconds_ago:-1\r\nmaster_sync_in_progress:0\r\nslave_repl_offset:37202502\r\n" +
				"master_link_down_since_seconds:-1\r\n",
			wantOffset: 37202502, wantSynced: false,
		},
		{
			name: "receiving its first full synchronization",
			info: "# Replication\r\nrole:slave\r\nmaster_host:10.244.0.5\r\nmaster_port:6379\r\nmaster_link_status:down\r\n" +
				"master_sync_in_progress:1\r\nslave_repl_offset:1234\r\nmaster_link_down_since_seconds:3\r\n",
			wantOffset: 1234, wantSynced: false,
		},
		{
			name: "no offset yet",
			info: "# Replication\r\nrole:slave\r\nmaster_link_status:down\r\nmaster_sync_in_progress:0\r\nslave_repl_offset:0\r\n" +
				"master_link_down_since_seconds:2\r\n",
			wantOffset: 0, wantSynced: false,
		},
		{
			name: "a primary",
			info: "# Replication\r\nrole:master\r\nconnected_slaves:1\r\nmaster_repl_offset:5000\r\n",
		},
		{name: "an answer without offset", info: "# Replication\r\nrole:slave\r\nmaster_link_status:up\r\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			offset, synced := replicaSyncState(ParseInfoAll(tc.info))
			if offset != tc.wantOffset || synced != tc.wantSynced {
				t.Errorf("replicaSyncState = (%d, %v), want (%d, %v)", offset, synced, tc.wantOffset, tc.wantSynced)
			}
		})
	}
}

// redkey-robin#211: the replication IDs say which shard's data a node holds, and the unset previous ID is not one.
func TestReplicationIDs(t *testing.T) {
	const a, b = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1", "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2"
	cases := []struct {
		name string
		info string
		want []string
	}{
		{"one ID", "role:slave\r\nmaster_replid:" + a + "\r\nmaster_replid2:" + unsetReplicationID + "\r\n", []string{a}},
		{"a previous ID", "role:master\r\nmaster_replid:" + a + "\r\nmaster_replid2:" + b + "\r\n", []string{a, b}},
		{"no IDs", "role:master\r\nmaster_repl_offset:1\r\n", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := replicationIDs(ParseInfoAll(tc.info))
			if len(got) != len(tc.want) || (len(got) > 0 && (got[0] != tc.want[0] || got[len(got)-1] != tc.want[len(tc.want)-1])) {
				t.Errorf("replicationIDs = %v, want %v", got, tc.want)
			}
		})
	}
}
