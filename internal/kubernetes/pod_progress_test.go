// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// snapshotTestPod is a pod whose Redis container runs, that is not Ready: nothing in Robin may depend on that condition.
func snapshotTestPod(name string, mutate func(*corev1.Pod)) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default", UID: types.UID("uid-" + name), Labels: clusterLabels("test-cluster"),
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			PodIP:      "10.0.0.1",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "redis", Started: new(true), State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
	mutate(pod)
	return pod
}

func notStarted(pod *corev1.Pod) {
	pod.Status.ContainerStatuses[0].Started = new(false)
}

func TestListPodSnapshots(t *testing.T) {
	now := metav1.NewTime(time.Now())
	pods := []*corev1.Pod{
		snapshotTestPod("test-cluster-10", func(*corev1.Pod) {}),
		snapshotTestPod("test-cluster-2", func(p *corev1.Pod) {
			notStarted(p)
			p.Status.ContainerStatuses[0].State = corev1.ContainerState{
				Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "Back-off pulling image"},
			}
		}),
		snapshotTestPod("test-cluster-3", func(p *corev1.Pod) {
			p.Status.Phase = corev1.PodPending
			p.Status.Conditions = append(p.Status.Conditions,
				corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable"})
			p.Status.ContainerStatuses = nil
		}),
		snapshotTestPod("test-cluster-4", func(p *corev1.Pod) {
			notStarted(p)
			p.Status.ContainerStatuses[0].State = corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137},
			}
		}),
		snapshotTestPod("test-cluster-5", func(p *corev1.Pod) { p.Status.ContainerStatuses[0].RestartCount = 3 }),
		snapshotTestPod("test-cluster-6", func(p *corev1.Pod) {
			p.DeletionTimestamp = &now
			p.Finalizers = []string{"test/finalizer"}
		}),
		snapshotTestPod("test-cluster-7", func(p *corev1.Pod) {
			p.Status.Phase = corev1.PodPending
			p.Status.ContainerStatuses = nil
		}),
		snapshotTestPod("test-cluster-8", notStarted),
		snapshotTestPod("test-cluster-9", func(p *corev1.Pod) {
			notStarted(p)
			p.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull"}}
		}),
		snapshotTestPod("other-cluster-0", func(p *corev1.Pod) { p.Labels = clusterLabels("other-cluster") }),
	}
	builder := fake.NewClientBuilder().WithScheme(testScheme)
	for _, p := range pods {
		builder = builder.WithObjects(p)
	}

	got, err := ListPodSnapshots(context.Background(), builder.Build(), "test-cluster", "default")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []PodSnapshot{
		{Name: "test-cluster-2", UID: "uid-test-cluster-2", Problem: "ImagePullBackOff"},
		{Name: "test-cluster-3", UID: "uid-test-cluster-3", Problem: "Unschedulable"},
		{Name: "test-cluster-4", UID: "uid-test-cluster-4", Problem: "OOMKilled"},
		{Name: "test-cluster-5", UID: "uid-test-cluster-5"}, // up, but its container restarted
		{Name: "test-cluster-6", UID: "uid-test-cluster-6", Terminating: true},
		{Name: "test-cluster-7", UID: "uid-test-cluster-7", Problem: "Pending"},
		{Name: "test-cluster-8", UID: "uid-test-cluster-8", Problem: "NotReady"},
		{Name: "test-cluster-9", UID: "uid-test-cluster-9", Problem: "ImagePullBackOff"}, // ErrImagePull is the same problem
		{Name: "test-cluster-10", UID: "uid-test-cluster-10", Up: true},                  // not Ready, which is not a problem
	}
	if len(got) != len(want) {
		t.Fatalf("got %d pods, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("pod %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}
