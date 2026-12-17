// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"fmt"
	"sort"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// PodSnapshot is what the progress watch of a configuration needs of a pod of the cluster: whether it is a different
// pod from the last cycle, whether it serves, and why it does not.
type PodSnapshot struct {
	Name string
	UID  string
	// Ready is true when the pod is Ready and none of its containers has restarted. A container that restarts
	// (CrashLoopBackOff) is Ready for a few seconds each time it starts, and that is not progress.
	Ready       bool
	Terminating bool
	// Problem is why the pod is not Ready, as Kubernetes says it: the waiting reason of a container (ImagePullBackOff,
	// CrashLoopBackOff, CreateContainerConfigError...), Unschedulable, or the phase. Empty when it is Ready or being
	// deleted.
	Problem string
}

// ListPodSnapshots returns the pods of the cluster, ordered by name, the way the StatefulSet orders them.
func ListPodSnapshots(ctx context.Context, c client.Client, clusterName, namespace string) ([]PodSnapshot, error) {
	podList := &corev1.PodList{}
	if err := c.List(ctx, podList, client.InNamespace(namespace), client.MatchingLabels(clusterLabels(clusterName))); err != nil {
		return nil, fmt.Errorf("listing cluster pods: %w", err)
	}
	snapshots := make([]PodSnapshot, 0, len(podList.Items))
	for i := range podList.Items {
		snapshots = append(snapshots, snapshotPod(&podList.Items[i]))
	}
	sort.Slice(snapshots, func(i, j int) bool {
		a, b := snapshots[i].Name, snapshots[j].Name
		if len(a) != len(b) {
			return len(a) < len(b)
		}
		return a < b
	})
	return snapshots, nil
}

func snapshotPod(pod *corev1.Pod) PodSnapshot {
	snapshot := PodSnapshot{Name: pod.Name, UID: string(pod.UID), Terminating: pod.DeletionTimestamp != nil}
	ready := isPodReady(pod)
	restarted := false
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].RestartCount > 0 {
			restarted = true
		}
	}
	snapshot.Ready = ready && !restarted
	if !ready && !snapshot.Terminating {
		snapshot.Problem = podProblem(pod)
	}
	return snapshot
}

func isPodReady(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

// podProblem says why a pod that is not Ready is not, with what Kubernetes reports, most specific first.
func podProblem(pod *corev1.Pod) string {
	statuses := append(append([]corev1.ContainerStatus{}, pod.Status.InitContainerStatuses...), pod.Status.ContainerStatuses...)
	for i := range statuses {
		if waiting := statuses[i].State.Waiting; waiting != nil && waiting.Reason != "" {
			// The kubelet alternates between ErrImagePull (the pull that failed) and ImagePullBackOff (the wait before
			// the next one): they are one problem, and naming both would change the message at every turn.
			if waiting.Reason == "ErrImagePull" {
				return "ImagePullBackOff"
			}
			return waiting.Reason
		}
	}
	for i := range statuses {
		if terminated := statuses[i].State.Terminated; terminated != nil && terminated.Reason != "" && terminated.ExitCode != 0 {
			return terminated.Reason
		}
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && cond.Reason != "" {
			return cond.Reason
		}
	}
	if pod.Status.Phase == corev1.PodPending {
		return string(corev1.PodPending)
	}
	return "NotReady"
}
