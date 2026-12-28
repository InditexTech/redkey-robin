// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// podUp reports whether the Redis container of a pod runs and has an address, which is all that Robin waits for before
// it talks to the node. The Ready condition is not used for it: a readiness probe can depend on the state of the whole
// cluster, and Robin would wait for the repair that it has to do (redkey-robin#213). It does not say that Redis
// answers: each flow finds that out when it connects, and retries.
//
// A container that was restarted in place counts, because it starts Redis again, except in a pod with the restart
// guard: Redis stays stopped there until Robin recreates the pod (see RecreateRestartedPods).
func podUp(pod *corev1.Pod) bool {
	if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning || pod.Status.PodIP == "" {
		return false
	}
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if cs.Name == redisContainerName {
			return cs.Started != nil && *cs.Started && !stoppedByRestartGuard(pod)
		}
	}
	return false
}

// AllPodsUp reports whether the pods of the ordinals below expected are up (see podUp). Only the pods of the StatefulSet
// that exists now count: the ones of a StatefulSet that was deleted to be created again with the same name (fast
// scaling) keep running, and are not marked as terminating, until the garbage collector gets to them.
func AllPodsUp(ctx context.Context, c client.Client, clusterName, namespace string, expected int32) (bool, error) {
	sts := &appsv1.StatefulSet{}
	if err := c.Get(ctx, types.NamespacedName{Name: clusterName, Namespace: namespace}, sts); err != nil {
		return false, err
	}
	podList := &corev1.PodList{}
	if err := c.List(ctx, podList, client.InNamespace(namespace), client.MatchingLabels(clusterLabels(clusterName))); err != nil {
		return false, fmt.Errorf("listing cluster pods: %w", err)
	}
	up := int32(0)
	for i := range podList.Items {
		pod := &podList.Items[i]
		ordinal, ok := podOrdinal(clusterName, pod.Name)
		if ok && ordinal < int(expected) && metav1.IsControlledBy(pod, sts) && podUp(pod) {
			up++
		}
	}
	return up >= expected, nil
}

// podOrdinal returns the StatefulSet ordinal of a pod of the cluster, from its name.
func podOrdinal(clusterName, podName string) (int, bool) {
	suffix, ok := strings.CutPrefix(podName, clusterName+"-")
	if !ok {
		return 0, false
	}
	ordinal, err := strconv.Atoi(suffix)
	return ordinal, err == nil
}
