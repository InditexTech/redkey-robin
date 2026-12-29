// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
)

// A configuration that cannot complete holds back the ones behind it, the one that corrects it included, and Robin
// never abandons an operation because it takes long (see progress.go). The owner of the cluster, who knows that it
// is stuck, can ask for the next change to be forced (redkey-operator#186): the operator marks the RedkeyConfig that
// it creates for it with ConfigForcedAnnotation. A forced configuration replaces the one that is InProgress, only when
// abandoning that one is safe, that is, when it has not moved any data: a Rolling N+1 upgrade that is still adding its
// extra pods (the case of an image that cannot be pulled). Robin then undoes what the upgrade left and applies the
// forced configuration as if the upgrade had never started. In any other state the forced configuration waits, and
// the Progressing condition of the stuck one says why (redkey-robin#42).
//
// The scale to zero look-ahead (ApplyScaleToZeroLookahead) is the other escape and does not need the mark.

// forcedBlock is why a forced configuration is waiting behind the one that is InProgress.
type forcedBlock struct {
	config string
	reason string
}

// isForced reports whether the operator marked the configuration as forced.
func isForced(cfg *redisv1.RedkeyConfig) bool {
	return cfg.Annotations[redisv1.ConfigForcedAnnotation] == redisv1.ConfigMarkValue
}

// forcedConfigAhead looks behind selected, which has to be InProgress, for the forced configuration that is to
// replace it: the last forced one that has not started. It returns it with the configurations that it replaces, in
// order: selected and the ones that have not started between them, which are skipped because each RedkeyConfig is a
// complete snapshot of the desired state. It returns nil when there is none. configs must be sorted by sequence.
func forcedConfigAhead(configs []redisv1.RedkeyConfig, selected *redisv1.RedkeyConfig) (forced *redisv1.RedkeyConfig, replaced []*redisv1.RedkeyConfig) {
	if selected == nil || selected.Status.ConfigPhase != redisv1.ConfigPhaseInProgress {
		return nil, nil
	}
	selectedIdx := indexOfConfig(configs, selected)
	if selectedIdx < 0 {
		return nil, nil
	}
	forcedIdx := -1
	for i := len(configs) - 1; i > selectedIdx; i-- {
		phase := configs[i].Status.ConfigPhase
		if (phase == redisv1.ConfigPhasePending || phase == "") && isForced(&configs[i]) {
			forcedIdx = i
			break
		}
	}
	if forcedIdx < 0 {
		return nil, nil
	}
	for i := selectedIdx; i < forcedIdx; i++ {
		phase := configs[i].Status.ConfigPhase
		if phase == redisv1.ConfigPhaseApplied || phase == redisv1.ConfigPhaseSuperseded {
			continue
		}
		replaced = append(replaced, &configs[i])
	}
	return &configs[forcedIdx], replaced
}

// replaceWithForcedConfig lets a forced configuration replace the one that is InProgress (selected) when abandoning
// it is safe. It returns the configuration to apply instead, or nil when nothing is replaced: there is no forced
// configuration, or it has to wait, in which case the reason is kept for the Progressing condition. The upgrade is
// undone before the configurations are marked Superseded, so a failure in between is retried from the start.
func (r *Reconciler) replaceWithForcedConfig(
	ctx context.Context, configs []redisv1.RedkeyConfig, previous, selected *redisv1.RedkeyConfig,
) (*redisv1.RedkeyConfig, error) {
	forced, replaced := forcedConfigAhead(configs, selected)
	if forced == nil {
		r.forcedBlocked = forcedBlock{}
		return nil, nil
	}

	safe, reason, err := r.clusterReconciler.canAbandonUpgrade(ctx, selected, previous)
	if err != nil {
		return nil, err
	}
	if !safe {
		if r.forcedBlocked.config != forced.Name || r.forcedBlocked.reason != reason {
			r.logger.Warn("The forced configuration cannot replace the one that is in progress",
				"forced", forced.Name, "inProgress", selected.Name, "reason", reason)
		}
		r.forcedBlocked = forcedBlock{config: forced.Name, reason: reason}
		return nil, nil
	}

	r.logger.Warn("Replacing the configuration that is in progress with the forced one",
		"forced", forced.Name, "forcedSequence", forced.Spec.Sequence,
		"replaced", configNames(replaced), "status", selected.Status.Status, "substatus", selected.Status.Substatus.Status)
	if err := r.clusterReconciler.abandonUpgrade(ctx, selected, previous); err != nil {
		return nil, fmt.Errorf("undoing the upgrade of %s: %w", selected.Name, err)
	}
	for _, cfg := range replaced {
		if err := r.markConfigSuperseded(ctx, cfg); err != nil {
			return nil, err
		}
	}
	r.forcedBlocked = forcedBlock{}
	return forced, nil
}

// canAbandonUpgrade reports whether the configuration that is InProgress can be replaced, and if it cannot, why. It
// can only when it is a Rolling N+1 upgrade that has not moved any data: it is adding its extra pods, which Robin
// meets into the cluster only when every one of them is up, so while one is not, nothing has changed in the
// cluster itself, only the StatefulSet, the ConfigMap and the Service. The Ready condition does not say it: extra pods
// that are part of the cluster can be not Ready because a shard is degraded (redkey-robin#213).
func (cr *ClusterReconciler) canAbandonUpgrade(ctx context.Context, stuck, previous *redisv1.RedkeyConfig) (bool, string, error) {
	switch {
	case stuck.Status.Status != redisv1.ClusterStatusUpgrading:
		return false, fmt.Sprintf("only an upgrade can be replaced and this operation is %s", stuck.Status.Status), nil
	case fastUpgradeEligible(stuck):
		return false, "a fast upgrade rebuilds the cluster and cannot be replaced", nil
	case previous == nil:
		return false, "there is no applied configuration to go back to", nil
	case stuck.Spec.Primaries != previous.Spec.Primaries || stuck.Spec.ReplicasPerPrimary != previous.Spec.ReplicasPerPrimary:
		return false, "its topology differs from the applied configuration", nil
	}
	if sub := stuck.Status.Substatus.Status; sub != "" && sub != redisv1.SubstatusUpgradeScalingUp {
		return false, fmt.Sprintf("the upgrade has already started to move shards (%s)", sub), nil
	}

	record, err := kubernetes.GetUpgradeState(ctx, cr.client, cr.clusterName, cr.namespace)
	if err != nil {
		return false, "", err
	}
	if record != "" {
		return false, "the upgrade has already recorded steps", nil
	}

	total := previous.Spec.Primaries + previous.Spec.Primaries*previous.Spec.ReplicasPerPrimary
	extra := upgradeExtraNodes(previous)
	replicas, err := kubernetes.GetStatefulSetReplicas(ctx, cr.client, cr.clusterName, cr.namespace)
	if err != nil {
		return false, "", err
	}
	if replicas != total && replicas != total+extra {
		return false, fmt.Sprintf("the StatefulSet has %d pods, not the %d or %d that the upgrade expects", replicas, total, total+extra), nil
	}

	pods, err := kubernetes.ListRedisPods(ctx, cr.client, cr.clusterName, cr.namespace)
	if err != nil {
		return false, "", err
	}
	up := int32(0)
	for ordinal := total; ordinal < total+extra; ordinal++ {
		if pod, ok := pods[int(ordinal)]; ok && pod.Up {
			up++
		}
	}
	if up == extra {
		return false, "its extra pods are up, so they may already be part of the cluster", nil
	}
	return true, "", nil
}

// abandonUpgrade puts the Kubernetes objects back as the last applied configuration left them, which is what the
// upgrade changed before it moved anything: the ConfigMap, the pod template, the Service and the PodDisruptionBudget,
// and the size of the StatefulSet, which drops the extra pods. Every step is idempotent, so a failure is retried.
//
// The template goes back to what the regular pods run, the config-checksum annotation included: the checksum of the
// applied configuration is only the same when the pods were created by an upgrade, and a cluster that was never
// upgraded has none, so stamping it would leave an update revision that no pod runs (redkey-robin#155).
func (cr *ClusterReconciler) abandonUpgrade(ctx context.Context, stuck, previous *redisv1.RedkeyConfig) error {
	owner, err := cr.getOwner(ctx)
	if err != nil {
		return fmt.Errorf("getting owner to undo the upgrade: %w", err)
	}
	cr.logger.Warn("Undoing the upgrade that makes no progress",
		"config", stuck.Name, "backTo", previous.Name, "image", previous.Spec.Image)

	password := cr.getPassword(ctx, previous)
	if err := kubernetes.UpdateConfigMap(ctx, cr.client, cr.clusterName, cr.namespace, previous, password); err != nil {
		return fmt.Errorf("restoring the ConfigMap: %w", err)
	}
	total := previous.Spec.Primaries + previous.Spec.Primaries*previous.Spec.ReplicasPerPrimary
	checksum := kubernetes.ComputeConfigChecksum(previous.Spec.Image, previous.Spec.Version, previous.Spec.RedisConfig)
	podsChecksum, found, err := kubernetes.RegularPodsConfigChecksum(ctx, cr.client, cr.clusterName, cr.namespace, int(total))
	if err != nil {
		return fmt.Errorf("reading the template that the pods run: %w", err)
	}
	if found {
		checksum = podsChecksum
	}
	if err := kubernetes.UpdateStatefulSetTemplate(ctx, cr.client, cr.clusterName, cr.namespace, previous, owner, checksum); err != nil {
		return fmt.Errorf("restoring the StatefulSet template: %w", err)
	}
	if err := kubernetes.ReconcileService(ctx, cr.client, previous, owner); err != nil {
		return fmt.Errorf("restoring the Service: %w", err)
	}
	if err := kubernetes.ReconcileAvailability(ctx, cr.client, previous, owner); err != nil {
		return fmt.Errorf("restoring the availability ConfigMap: %w", err)
	}
	if err := kubernetes.ReconcilePDB(ctx, cr.client, previous, owner); err != nil {
		return fmt.Errorf("restoring the PodDisruptionBudget: %w", err)
	}
	if err := kubernetes.ScaleStatefulSet(ctx, cr.client, cr.clusterName, cr.namespace, total); err != nil {
		return fmt.Errorf("removing the extra pods: %w", err)
	}
	return kubernetes.DeleteUpgradeState(ctx, cr.client, cr.clusterName, cr.namespace)
}
