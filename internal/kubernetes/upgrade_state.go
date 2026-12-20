// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
)

// ComponentUpgradeState labels the ConfigMap that records the progress of a Rolling N+1 upgrade.
const ComponentUpgradeState = "upgrade-state"

// upgradeStateKey is the ConfigMap data key holding the serialized upgrade record.
const upgradeStateKey = "state"

// RedisPodStatus is the Kubernetes view of one Redis pod of the cluster.
type RedisPodStatus struct {
	Ordinal     int
	Ready       bool
	Terminating bool
	// Revision is the pod's controller-revision-hash label.
	Revision string
	// ConfigChecksum is the config-checksum annotation that the pod got from the pod template it was created from,
	// empty when the template had none (a cluster that was never upgraded).
	ConfigChecksum string
	// OOMKilled reports whether the Redis container was last terminated by an OOM kill.
	OOMKilled bool
	// Addr is the pod's Redis address (IP:port), empty when the pod has no IP yet.
	Addr string
}

// ListRedisPods returns the Redis pods of the cluster keyed by StatefulSet ordinal.
func ListRedisPods(ctx context.Context, c client.Client, clusterName, namespace string) (map[int]RedisPodStatus, error) {
	podList := &corev1.PodList{}
	if err := c.List(ctx, podList, client.InNamespace(namespace), client.MatchingLabels(clusterLabels(clusterName))); err != nil {
		return nil, fmt.Errorf("listing cluster pods: %w", err)
	}
	out := make(map[int]RedisPodStatus, len(podList.Items))
	for i := range podList.Items {
		pod := &podList.Items[i]
		suffix, ok := strings.CutPrefix(pod.Name, clusterName+"-")
		if !ok {
			continue
		}
		ordinal, err := strconv.Atoi(suffix)
		if err != nil {
			continue
		}
		st := RedisPodStatus{
			Ordinal:        ordinal,
			Terminating:    pod.DeletionTimestamp != nil,
			Revision:       pod.Labels[PodTemplateHashLabel],
			ConfigChecksum: pod.Annotations[ConfigChecksumAnnotation],
		}
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
				st.Ready = true
			}
		}
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Name == redisContainerName && cs.LastTerminationState.Terminated != nil &&
				cs.LastTerminationState.Terminated.Reason == "OOMKilled" {
				st.OOMKilled = true
			}
		}
		if pod.Status.PodIP != "" {
			st.Addr = fmt.Sprintf("%s:%d", pod.Status.PodIP, RedisPort)
		}
		out[ordinal] = st
	}
	return out, nil
}

// RegularPodsConfigChecksum returns the config-checksum annotation that the regular pods of the cluster (the ones with
// an ordinal below regularTotal, not the extra pods of an upgrade) got from the pod template they run, and whether
// there is any such pod. It is "" for a cluster that was never upgraded, whose template has no checksum. When the pods
// differ, the most common value wins and the lowest ordinal breaks a tie: a pod that was recreated while an upgrade was
// stuck carries the template of that upgrade (redkey-robin#155).
func RegularPodsConfigChecksum(ctx context.Context, c client.Client, clusterName, namespace string, regularTotal int) (string, bool, error) {
	pods, err := ListRedisPods(ctx, c, clusterName, namespace)
	if err != nil {
		return "", false, err
	}
	counts := map[string]int{}
	first := map[string]int{}
	for ordinal, pod := range pods {
		if ordinal >= regularTotal || pod.Terminating {
			continue
		}
		counts[pod.ConfigChecksum]++
		if lowest, seen := first[pod.ConfigChecksum]; !seen || ordinal < lowest {
			first[pod.ConfigChecksum] = ordinal
		}
	}
	best, found := "", false
	for checksum, n := range counts {
		if !found || n > counts[best] || n == counts[best] && first[checksum] < first[best] {
			best, found = checksum, true
		}
	}
	return best, found, nil
}

// UpgradeStateName returns the name of the ConfigMap recording a Rolling N+1 upgrade.
func UpgradeStateName(clusterName string) string {
	return clusterName + "-upgrade-state"
}

// GetUpgradeState returns the serialized upgrade record, "" when none exists.
func GetUpgradeState(ctx context.Context, c client.Client, clusterName, namespace string) (string, error) {
	cm := &corev1.ConfigMap{}
	err := c.Get(ctx, types.NamespacedName{Name: UpgradeStateName(clusterName), Namespace: namespace}, cm)
	if errors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("getting upgrade state ConfigMap: %w", err)
	}
	return cm.Data[upgradeStateKey], nil
}

// SaveUpgradeState writes the serialized upgrade record in a single create or update, owned by the
// Redkey so it is garbage collected with it.
func SaveUpgradeState(ctx context.Context, c client.Client, clusterName, namespace string, owner *redisv1.Redkey, state string) error {
	cm := &corev1.ConfigMap{}
	err := c.Get(ctx, types.NamespacedName{Name: UpgradeStateName(clusterName), Namespace: namespace}, cm)
	if errors.IsNotFound(err) {
		cm = &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      UpgradeStateName(clusterName),
				Namespace: namespace,
				Labels:    map[string]string{ClusterLabel: clusterName, ComponentLabel: ComponentUpgradeState},
			},
			Data: map[string]string{upgradeStateKey: state},
		}
		if err := controllerutil.SetOwnerReference(owner, cm, c.Scheme()); err != nil {
			return fmt.Errorf("setting owner of upgrade state ConfigMap: %w", err)
		}
		if err := c.Create(ctx, cm); err != nil {
			return fmt.Errorf("creating upgrade state ConfigMap: %w", err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("getting upgrade state ConfigMap: %w", err)
	}
	cm.Data = map[string]string{upgradeStateKey: state}
	if err := c.Update(ctx, cm); err != nil {
		return fmt.Errorf("updating upgrade state ConfigMap: %w", err)
	}
	return nil
}

// DeleteUpgradeState removes the upgrade record. A missing ConfigMap is treated as success.
func DeleteUpgradeState(ctx context.Context, c client.Client, clusterName, namespace string) error {
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: UpgradeStateName(clusterName), Namespace: namespace}}
	if err := c.Delete(ctx, cm); err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("deleting upgrade state ConfigMap: %w", err)
	}
	return nil
}
