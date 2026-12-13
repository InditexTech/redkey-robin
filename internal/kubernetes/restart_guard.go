// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// restartedGuardedPods returns the pods that start Redis through the restart guard and whose Redis
// container has been restarted: it did not start Redis again (see RestartGuardScript), so the pod is
// left without a node until it is recreated. Pods without the guard, such as those created before it
// existed, are not returned: their container restarted Redis, and the node is part of the cluster
// again.
func restartedGuardedPods(pods []corev1.Pod) []*corev1.Pod {
	var out []*corev1.Pod
	for i := range pods {
		pod := &pods[i]
		if pod.DeletionTimestamp != nil || pod.Annotations[RestartGuardAnnotation] != "true" {
			continue
		}
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Name == redisContainerName && cs.RestartCount > 0 {
				out = append(out, pod)
				break
			}
		}
	}
	return out
}

// RecreateRestartedPods deletes the pods of the cluster whose Redis container was restarted in place
// and does not start Redis again because of the restart guard, so the StatefulSet creates them again
// with a new IP and a new node. The pod is deleted only if it still is the one that was listed. It
// returns the names of the pods it deleted.
func RecreateRestartedPods(ctx context.Context, c client.Client, clusterName, namespace string) ([]string, error) {
	podList := &corev1.PodList{}
	if err := c.List(ctx, podList, client.InNamespace(namespace), client.MatchingLabels(clusterLabels(clusterName))); err != nil {
		return nil, fmt.Errorf("listing cluster pods: %w", err)
	}
	var deleted []string
	for _, pod := range restartedGuardedPods(podList.Items) {
		uid := pod.UID
		err := c.Delete(ctx, pod, client.Preconditions{UID: &uid})
		if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return deleted, fmt.Errorf("deleting pod %s: %w", pod.Name, err)
		}
		if err == nil {
			deleted = append(deleted, pod.Name)
		}
	}
	return deleted, nil
}
