// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"fmt"
	"strings"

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
		if pod := &pods[i]; pod.DeletionTimestamp == nil && stoppedByRestartGuard(pod) {
			out = append(out, pod)
		}
	}
	return out
}

// stoppedByRestartGuard reports whether the pod starts Redis through the restart guard and its Redis container was
// restarted: Redis stays stopped in it.
func stoppedByRestartGuard(pod *corev1.Pod) bool {
	if pod.Annotations[RestartGuardAnnotation] != "true" {
		return false
	}
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if cs.Name == redisContainerName && cs.RestartCount > 0 {
			return true
		}
	}
	return false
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

// WhyPodWillNotAnswer says why the Redis node of a pod will not answer again at addr (IP:port), or "" when it may.
// It is what a retry of a connection has to know to stop waiting (redkey-robin#138):
//   - the pod no longer exists, is being deleted, or has another IP, so the address is stale or about to be;
//   - the pod starts Redis through the restart guard and its container was restarted in place, so Redis stays
//     stopped until Robin recreates the pod (see RecreateRestartedPods). The kubelet reports the restart some time
//     after the crash, so a cycle that started right after it did not see it and went on to wait for a node that
//     could not answer.
//
// A pod without the guard (a persistent cluster) is not on the list: its container starts Redis again at the same
// address, and waiting for it is right.
func WhyPodWillNotAnswer(ctx context.Context, c client.Client, clusterName, namespace, name, addr string) (string, error) {
	pod := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, pod); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Sprintf("pod %s no longer exists", name), nil
		}
		return "", fmt.Errorf("getting pod %s: %w", name, err)
	}
	if pod.DeletionTimestamp != nil {
		return fmt.Sprintf("pod %s is being deleted", name), nil
	}
	if ip, _, ok := strings.Cut(addr, ":"); ok && pod.Status.PodIP != "" && pod.Status.PodIP != ip {
		return fmt.Sprintf("pod %s has the IP %s now", name, pod.Status.PodIP), nil
	}
	if len(restartedGuardedPods([]corev1.Pod{*pod})) > 0 {
		return fmt.Sprintf("the Redis container of pod %s was restarted in place and the restart guard keeps Redis "+
			"stopped until the pod is recreated", name), nil
	}
	return "", nil
}
