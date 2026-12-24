// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// FormClusterForTest runs formCluster on the given nodes, for the integration tests that run it against real Redis.
func (cr *ClusterReconciler) FormClusterForTest(
	ctx context.Context, config *redisv1.RedkeyConfig, nodes []*redis.Node,
) bool {
	return cr.formCluster(ctx, config, nodes)
}
