// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"

// DetermineStatusTransition decides the next cluster status based on the detected changes.
// It returns the new status string, or an empty string if no status transition is needed
// (e.g. only Robin config changed, which is handled by hot-reload).
//
// Transition rules:
//   - Only Robin changes → "" (no transition; mark as Applied)
//   - Service override and PDB changes (with or without Robin and auth changes) → "" (no transition; applied in
//     place and marked as Applied, redkey-robin#81)
//   - Topology scale to zero → ScalingToZero
//   - Topology scale-up → ScalingUp
//   - Topology scale-down → ScalingDown
//   - Kubernetes/Redis config changes only (no topology) → Upgrading
//   - Topology + other changes → scaling status takes priority (ScalingUp/ScalingDown).
//     When the scaling completes, finishScaling goes on with the rest (remainingOperationStatus) instead of
//     marking the configuration as Applied (redkey-robin#194).
func DetermineStatusTransition(report ChangeReport) string {
	// No changes or only Robin changes: no status transition.
	if !report.HasAnyChange() || report.OnlyRobinChanges() {
		return ""
	}

	// PurgeKeysOnRebalance alone (without other cluster changes) doesn't require a transition.
	if report.HasPurgeKeysOnRebalanceChange && !report.RequiresClusterOperation() && !report.HasRobinChanges {
		return ""
	}

	// Topology changes take priority.
	if report.HasTopologyChanges {
		switch report.TopologyScaleDirection {
		case ScaleToZero:
			return redisv1.ClusterStatusScalingToZero
		case ScaleUp:
			return redisv1.ClusterStatusScalingUp
		case ScaleDown:
			return redisv1.ClusterStatusScalingDown
		}
	}

	// Non-topology cluster changes (Kubernetes objects or Redis config).
	if report.HasKubernetesChanges || report.HasRedisConfigChanges {
		return redisv1.ClusterStatusUpgrading
	}

	return ""
}

// remainingOperationStatus returns the status of the operation that the changes in report still need once the
// topology is applied: the changes of the pod template and of the Redis configuration go through an upgrade, and
// "" means that nothing is left (the Service and PDB changes, and the auth and Robin ones, do not need an operation).
func remainingOperationStatus(report ChangeReport) string {
	return DetermineStatusTransition(ChangeReport{
		HasKubernetesChanges:  report.HasKubernetesChanges,
		HasRedisConfigChanges: report.HasRedisConfigChanges,
	})
}
