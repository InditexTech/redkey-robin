// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/inditextech/redkey-robin/internal/redis"
)

// shardView is one primary and two replicas.
func shardView() []redis.ClusterNode {
	return []redis.ClusterNode{
		{ID: "p", Addr: "10.0.0.1:6379@16379", IP: "10.0.0.1", Flags: "master", Primary: "-", State: "connected", Slots: "0-16383"},
		{ID: "r1", Addr: "10.0.0.2:6379@16379", IP: "10.0.0.2", Flags: "slave", Primary: "p", State: "connected"},
		{ID: "r2", Addr: "10.0.0.3:6379@16379", IP: "10.0.0.3", Flags: "slave", Primary: "p", State: "connected"},
	}
}

func shardNodes() []Node {
	return []Node{
		{Name: "c-0", Addr: "10.0.0.1:6379"}, {Name: "c-1", Addr: "10.0.0.2:6379"}, {Name: "c-2", Addr: "10.0.0.3:6379"},
	}
}

func shardClients(r1, r2 redis.ReplicaLink, r2Err error) map[string]*fakeClusterClient {
	healthy := func(link redis.ReplicaLink, err error) *fakeClusterClient {
		return &fakeClusterClient{
			clusterInfo:  healthyClusterInfo(),
			clusterNodes: shardView(),
			clusterCheck: &redis.ClusterCheckResult{CommandCodeOutput: 0},
			replicaLink:  link,
			replicaErr:   err,
		}
	}
	return map[string]*fakeClusterClient{
		"10.0.0.1:6379": healthy(redis.ReplicaLink{ID: "p"}, nil),
		"10.0.0.2:6379": healthy(r1, nil),
		"10.0.0.3:6379": healthy(r2, r2Err),
	}
}

func linked(id, master string) redis.ReplicaLink {
	return redis.ReplicaLink{ID: id, Replica: true, MasterID: "p", LinkUp: true, MasterHost: master, MasterPort: 6379}
}

func TestChecker_ReplicaLinks(t *testing.T) {
	cases := []struct {
		name       string
		r2         redis.ReplicaLink
		r2Err      error
		wantOK     bool
		wantIssues int
		wantStale  bool
		wantSync   bool
	}{
		{name: "every replica linked", r2: linked("r2", "10.0.0.1"), wantOK: true},
		{
			name:       "a replica that never connected",
			r2:         redis.ReplicaLink{ID: "r2", Replica: true, MasterID: "p", MasterHost: "10.0.0.1", MasterPort: 6379},
			wantIssues: 1,
		},
		{
			name:       "a replica that follows the old address of its primary",
			r2:         redis.ReplicaLink{ID: "r2", Replica: true, MasterID: "p", MasterHost: "10.0.0.99", MasterPort: 6379},
			wantIssues: 1, wantStale: true,
		},
		{
			name: "a replica loading a full synchronization",
			r2: redis.ReplicaLink{ID: "r2", Replica: true, MasterID: "p", Syncing: true, MasterHost: "10.0.0.1",
				MasterPort: 6379},
			wantIssues: 1, wantSync: true,
		},
		{name: "a node that cannot be asked", r2Err: errors.New("unreachable")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			checker := NewChecker(nil, fakeFactory(shardClients(linked("r1", "10.0.0.1"), tc.r2, tc.r2Err)), 2*time.Second)
			report, err := checker.Check(context.Background(), shardNodes(), "", 1, 2)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if report.ReplicaLinksOK != tc.wantOK {
				t.Fatalf("ReplicaLinksOK = %t, want %t", report.ReplicaLinksOK, tc.wantOK)
			}
			if report.Healthy != tc.wantOK {
				t.Fatalf("Healthy = %t, want %t: an unlinked replica is not a healthy cluster", report.Healthy, tc.wantOK)
			}
			if len(report.UnlinkedReplicas) != tc.wantIssues {
				t.Fatalf("issues = %+v, want %d", report.UnlinkedReplicas, tc.wantIssues)
			}
			if tc.wantIssues == 1 {
				issue := report.UnlinkedReplicas[0]
				if issue.ID != "r2" || issue.MasterID != "p" || issue.Stale != tc.wantStale || issue.Syncing != tc.wantSync {
					t.Fatalf("unexpected issue %+v", issue)
				}
			}
		})
	}
}
