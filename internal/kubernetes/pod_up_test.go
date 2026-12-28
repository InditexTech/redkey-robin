// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"fmt"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestPodUp(t *testing.T) {
	now := metav1.Now()
	for name, tc := range map[string]struct {
		mutate func(*corev1.Pod)
		want   bool
	}{
		"its Redis container runs, although it is not Ready": {func(*corev1.Pod) {}, true},
		"no address yet":                {func(p *corev1.Pod) { p.Status.PodIP = "" }, false},
		"being deleted":                 {func(p *corev1.Pod) { p.DeletionTimestamp = &now }, false},
		"not running":                   {func(p *corev1.Pod) { p.Status.Phase = corev1.PodPending }, false},
		"the container has not started": {func(p *corev1.Pod) { p.Status.ContainerStatuses[0].Started = new(false) }, false},
		"the kubelet has not said":      {func(p *corev1.Pod) { p.Status.ContainerStatuses[0].Started = nil }, false},
		"only another container runs":   {func(p *corev1.Pod) { p.Status.ContainerStatuses[0].Name = "sidecar" }, false},
		"restarted in place, Redis runs again": {
			func(p *corev1.Pod) { p.Status.ContainerStatuses[0].RestartCount = 2 }, true},
		"restarted in place with the restart guard, Redis stays stopped": {func(p *corev1.Pod) {
			p.Annotations = map[string]string{RestartGuardAnnotation: "true"}
			p.Status.ContainerStatuses[0].RestartCount = 1
		}, false},
	} {
		if got := podUp(snapshotTestPod("test-cluster-0", tc.mutate)); got != tc.want {
			t.Errorf("%s: podUp = %v, want %v", name, got, tc.want)
		}
	}
}

func TestAllPodsUp(t *testing.T) {
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "default", UID: "current"}}
	previous := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "default", UID: "deleted"}}
	podsOf := func(owner *appsv1.StatefulSet, ordinals ...int) []client.Object {
		out := make([]client.Object, 0, len(ordinals)+1)
		for _, o := range ordinals {
			out = append(out, snapshotTestPod(fmt.Sprintf("test-cluster-%d", o), func(p *corev1.Pod) {
				p.OwnerReferences = []metav1.OwnerReference{
					*metav1.NewControllerRef(owner, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))}
			}))
		}
		return out
	}
	for name, tc := range map[string]struct {
		objs []client.Object
		want bool
	}{
		"every pod":   {podsOf(sts, 0, 1, 2), true},
		"one missing": {podsOf(sts, 0, 2), false},
		"an extra pod is not one of the expected":          {podsOf(sts, 0, 1, 3), false},
		"the pods of a StatefulSet that was created again": {podsOf(previous, 0, 1, 2), false},
	} {
		c := fake.NewClientBuilder().WithScheme(testScheme).WithObjects(append(tc.objs, sts)...).Build()
		got, err := AllPodsUp(context.Background(), c, "test-cluster", "default", 3)
		if err != nil || got != tc.want {
			t.Errorf("%s: AllPodsUp = %v, %v, want %v", name, got, err, tc.want)
		}
	}

	c := fake.NewClientBuilder().WithScheme(testScheme).Build()
	if _, err := AllPodsUp(context.Background(), c, "test-cluster", "default", 3); err == nil {
		t.Error("expected an error without a StatefulSet")
	}
}
