// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"reflect"

	v1 "k8s.io/api/core/v1"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
)

// ScaleDirection represents the direction of a topology change.
type ScaleDirection int

const (
	// NoScale indicates no topology change.
	NoScale ScaleDirection = iota
	// ScaleUp indicates the cluster needs to grow.
	ScaleUp
	// ScaleDown indicates the cluster needs to shrink.
	ScaleDown
	// ScaleToZero indicates the cluster is scaling to zero primaries.
	ScaleToZero
)

// ChangeReport holds the categorized results of comparing two RedkeyConfigSpec values.
type ChangeReport struct {
	// HasRobinChanges is true when the RobinConfig operational settings differ.
	HasRobinChanges bool

	// HasTopologyChanges is true when Primaries and/or ReplicasPerPrimary differ.
	HasTopologyChanges bool

	// HasKubernetesChanges is true when fields affecting K8s objects differ
	// (Labels, Annotations, Resources, Image, Override.StatefulSet, Availability.FailoverOnShutdown, Storage,
	// StorageClassName, Ephemeral, DeletePVC).
	HasKubernetesChanges bool

	// HasInPlaceChanges is true when fields that are applied to the Service or the PodDisruptionBudget differ
	// (Override.Service, Pdb). They never touch the pod template, so they are applied in place, without an
	// operation on the cluster (redkey-robin#81).
	HasInPlaceChanges bool

	// HasRedisConfigChanges is true when Redis configuration fields differ
	// (RedisConfig, Version).
	HasRedisConfigChanges bool

	// HasAuthChanges is true when the Auth configuration differs.
	HasAuthChanges bool

	// HasPurgeKeysOnRebalanceChange is true when PurgeKeysOnRebalance differs.
	HasPurgeKeysOnRebalanceChange bool

	// TopologyScaleDirection indicates the direction of topology change.
	TopologyScaleDirection ScaleDirection

	// PrimariesDelta is target.Primaries - previous.Primaries.
	PrimariesDelta int32

	// ReplicasDelta is target.ReplicasPerPrimary - previous.ReplicasPerPrimary.
	ReplicasDelta int32
}

// OnlyRobinChanges returns true if only Robin configuration changed (no cluster operations required).
func (r ChangeReport) OnlyRobinChanges() bool {
	return r.HasRobinChanges &&
		!r.HasTopologyChanges &&
		!r.HasKubernetesChanges &&
		!r.HasRedisConfigChanges &&
		!r.HasPurgeKeysOnRebalanceChange
}

// OnlyInPlaceChanges returns true if the Service and/or the PDB changed and nothing that requires an operation on
// the cluster did (Robin and auth changes do not).
func (r ChangeReport) OnlyInPlaceChanges() bool {
	return r.HasInPlaceChanges && !r.RequiresClusterOperation()
}

// RequiresClusterOperation returns true if any change requires an operation on the cluster.
func (r ChangeReport) RequiresClusterOperation() bool {
	return r.HasTopologyChanges || r.HasKubernetesChanges || r.HasRedisConfigChanges
}

// HasAnyChange returns true if any difference was detected.
func (r ChangeReport) HasAnyChange() bool {
	return r.HasRobinChanges ||
		r.HasTopologyChanges ||
		r.HasKubernetesChanges ||
		r.HasInPlaceChanges ||
		r.HasRedisConfigChanges ||
		r.HasAuthChanges ||
		r.HasPurgeKeysOnRebalanceChange
}

// DetectChanges compares two RedkeyConfigSpec values and returns a categorized
// report of what changed. Control fields (Sequence, SkipIfSuperseded) are ignored.
func DetectChanges(previous, target redisv1.RedkeyConfigSpec) ChangeReport {
	var report ChangeReport

	// Topology changes: Primaries and ReplicasPerPrimary.
	report.PrimariesDelta = target.Primaries - previous.Primaries
	report.ReplicasDelta = target.ReplicasPerPrimary - previous.ReplicasPerPrimary

	if report.PrimariesDelta != 0 || report.ReplicasDelta != 0 {
		report.HasTopologyChanges = true
		report.TopologyScaleDirection = determineScaleDirection(report.PrimariesDelta, report.ReplicasDelta, target.Primaries)
	}

	// Robin config changes.
	report.HasRobinChanges = !robinConfigEqual(previous.RobinConfig, target.RobinConfig)

	// Kubernetes object changes.
	report.HasKubernetesChanges = detectKubernetesChanges(previous, target)

	// Service and PodDisruptionBudget changes, applied in place.
	report.HasInPlaceChanges = detectInPlaceChanges(previous, target)

	// Redis config changes (RedisConfig, Version — NOT Auth).
	report.HasRedisConfigChanges = detectRedisConfigChanges(previous, target)

	// Auth change (separate from HasRedisConfigChanges so it can be applied
	// via CONFIG SET hot-reload without triggering a cluster operation).
	report.HasAuthChanges = previous.Auth != target.Auth

	// PurgeKeysOnRebalance change.
	report.HasPurgeKeysOnRebalanceChange = !boolPtrEqual(previous.PurgeKeysOnRebalance, target.PurgeKeysOnRebalance)

	return report
}

// determineScaleDirection decides the scale direction.
// Primaries direction takes precedence; if primaries are unchanged, replicas direction is used.
// Scaling to 0 primaries is a special case (ScaleToZero).
func determineScaleDirection(primariesDelta, replicasDelta int32, targetPrimaries int32) ScaleDirection {
	if targetPrimaries == 0 {
		return ScaleToZero
	}
	if primariesDelta > 0 {
		return ScaleUp
	}
	if primariesDelta < 0 {
		return ScaleDown
	}
	// Primaries unchanged — use replicas direction.
	if replicasDelta > 0 {
		return ScaleUp
	}
	if replicasDelta < 0 {
		return ScaleDown
	}
	return NoScale
}

// detectKubernetesChanges returns true if any field affecting Kubernetes objects differs.
func detectKubernetesChanges(previous, target redisv1.RedkeyConfigSpec) bool {
	if previous.Image != target.Image {
		return true
	}
	if previous.Ephemeral != target.Ephemeral {
		return true
	}
	if previous.Storage != target.Storage {
		return true
	}
	if previous.StorageClassName != target.StorageClassName {
		return true
	}
	if pvcDeletionEnabled(previous.DeletePVC) != pvcDeletionEnabled(target.DeletePVC) {
		return true
	}
	if !labelsPtrEqual(previous.Labels, target.Labels) {
		return true
	}
	if !annotationsPtrEqual(previous.Annotations, target.Annotations) {
		return true
	}
	if !resourcesEqual(previous.Resources, target.Resources) {
		return true
	}
	// Only the changes of the pod template count, and only in a cluster with replicas: a cluster that goes to 0
	// replicas keeps the hook and the probe, which only check that Redis answers there, instead of being upgraded to
	// remove them, which would be a Fast Upgrade that deletes every key of an ephemeral cluster.
	if target.ReplicasPerPrimary > 0 &&
		(kubernetes.FailsOverOnShutdown(previous) != kubernetes.FailsOverOnShutdown(target) ||
			kubernetes.ReadinessProbeEnabled(previous) != kubernetes.ReadinessProbeEnabled(target)) {
		return true
	}
	if !statefulSetOverrideEqual(previous.Override, target.Override) {
		return true
	}
	return false
}

// detectInPlaceChanges returns true if any field that is only applied to the Service, the PodDisruptionBudget or the
// availability ConfigMap differs: the Service override, the PDB and the mode of the readiness probe. None is part of
// the pod template.
func detectInPlaceChanges(previous, target redisv1.RedkeyConfigSpec) bool {
	modeChanged := kubernetes.ReadinessProbeEnabled(previous) && kubernetes.ReadinessProbeEnabled(target) &&
		previous.Availability.Readiness != target.Availability.Readiness
	return modeChanged || !serviceOverrideEqual(previous.Override, target.Override) ||
		!pdbEqual(previous.Pdb, target.Pdb)
}

// detectRedisConfigChanges returns true if any Redis configuration field differs
// (RedisConfig, Version). Auth changes are detected separately via HasAuthChanges.
func detectRedisConfigChanges(previous, target redisv1.RedkeyConfigSpec) bool {
	if previous.RedisConfig != target.RedisConfig {
		return true
	}
	if previous.Version != target.Version {
		return true
	}
	return false
}

// --- Nil-safe comparison helpers ---

func boolPtrEqual(a, b *bool) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func labelsPtrEqual(a, b *map[string]string) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return reflect.DeepEqual(*a, *b)
}

func annotationsPtrEqual(a, b *map[string]string) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return reflect.DeepEqual(*a, *b)
}

func resourcesEqual(a, b *v1.ResourceRequirements) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return reflect.DeepEqual(*a, *b)
}

// statefulSetOverrideEqual compares the StatefulSet part of the overrides: it is what ends up in the pod template.
func statefulSetOverrideEqual(a, b *redisv1.RedkeyOverrideSpec) bool {
	var sa, sb *redisv1.PartialStatefulSet
	if a != nil {
		sa = a.StatefulSet
	}
	if b != nil {
		sb = b.StatefulSet
	}
	return reflect.DeepEqual(sa, sb)
}

// serviceOverrideEqual compares the Service part of the overrides.
func serviceOverrideEqual(a, b *redisv1.RedkeyOverrideSpec) bool {
	var sa, sb *redisv1.PartialService
	if a != nil {
		sa = a.Service
	}
	if b != nil {
		sb = b.Service
	}
	return reflect.DeepEqual(sa, sb)
}

func pdbEqual(a, b redisv1.Pdb) bool {
	return reflect.DeepEqual(a, b)
}

// robinConfigEqual compares two RobinConfig pointers for equality.
func robinConfigEqual(a, b *redisv1.RobinConfig) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if !robinReconcilerEqual(a.Reconciler, b.Reconciler) {
		return false
	}
	if !robinClusterEqual(a.Cluster, b.Cluster) {
		return false
	}
	if !robinMetricsEqual(a.Metrics, b.Metrics) {
		return false
	}
	if !robinProfilingEqual(a.Profiling, b.Profiling) {
		return false
	}
	return true
}

func robinReconcilerEqual(a, b *redisv1.RobinConfigReconciler) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if !intPtrEqual(a.IntervalSeconds, b.IntervalSeconds) {
		return false
	}
	if !intPtrEqual(a.IntervalOnErrorSeconds, b.IntervalOnErrorSeconds) {
		return false
	}
	if !intPtrEqual(a.IntervalOnWaitSeconds, b.IntervalOnWaitSeconds) {
		return false
	}
	return true
}

func robinClusterEqual(a, b *redisv1.RobinConfigCluster) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if !intPtrEqual(a.ConnectionMaxRetries, b.ConnectionMaxRetries) {
		return false
	}
	if !intPtrEqual(a.ConnectionBackOffSeconds, b.ConnectionBackOffSeconds) {
		return false
	}
	if !intPtrEqual(a.ClusterCommandTimeoutSeconds, b.ClusterCommandTimeoutSeconds) {
		return false
	}
	if !intPtrEqual(a.ClusterMeetWaitSeconds, b.ClusterMeetWaitSeconds) {
		return false
	}
	if !intPtrEqual(a.RebalanceTimeoutSeconds, b.RebalanceTimeoutSeconds) {
		return false
	}
	return true
}

func robinMetricsEqual(a, b *redisv1.RobinConfigMetrics) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if !intPtrEqual(a.CollectionIntervalSeconds, b.CollectionIntervalSeconds) {
		return false
	}
	if !reflect.DeepEqual(a.RedisInfoKeys, b.RedisInfoKeys) {
		return false
	}
	if !reflect.DeepEqual(a.MetricsLabels, b.MetricsLabels) {
		return false
	}
	return true
}

func robinProfilingEqual(a, b *redisv1.RobinConfigProfiling) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return boolPtrEqual(a.Enabled, b.Enabled)
}

func intPtrEqual(a, b *int) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}
