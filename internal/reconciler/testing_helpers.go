// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	runtimeconfig "github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// FormClusterForTest runs formCluster on the given nodes, for the integration tests that run it against real Redis.
func (cr *ClusterReconciler) FormClusterForTest(
	ctx context.Context, config *redisv1.RedkeyConfig, nodes []*redis.Node,
) bool {
	return cr.formCluster(ctx, config, nodes)
}

// RemoveNodesForTest runs removeNodes, for the integration tests that run it against real Redis.
func (cr *ClusterReconciler) RemoveNodesForTest(ctx context.Context, keep, remove []*redis.Node) error {
	return cr.removeNodes(ctx, keep, remove)
}

// ReleaseFailoverForTest runs the sweep that turns the automatic failover back on with the nodes and the report that
// the health cycle gives it, for the integration tests that run it against real Redis.
func ReleaseFailoverForTest(ctx context.Context, nodes []health.Node, report *health.Report) {
	hr := NewHealthReconciler(nil, func(addr, password string) *redis.Client { return redis.NewClient(addr, password) },
		runtimeconfig.NewRuntimeConfig(), nil)
	hr.releaseFailover(ctx, nodes, "", report)
}

// FormerPrimaryForTest returns the primary that claims slots that others have taken over, for the integration tests that
// run it against real Redis.
func FormerPrimaryForTest(nodes []*redis.Node) *redis.Node {
	former, _ := formerPrimary(nodes)
	return former
}
