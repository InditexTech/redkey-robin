// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func answerTestPod(mutate func(*corev1.Pod)) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-cluster-6", Namespace: "default", Labels: clusterLabels("test-cluster"),
			Annotations: map[string]string{RestartGuardAnnotation: "true"},
		},
		Status: corev1.PodStatus{
			PodIP:             "10.0.0.51",
			ContainerStatuses: []corev1.ContainerStatus{{Name: redisContainerName}},
		},
	}
	mutate(pod)
	return pod
}

func TestWhyPodWillNotAnswer(t *testing.T) {
	now := metav1.Now()
	for name, tc := range map[string]struct {
		pod  *corev1.Pod
		want string // a part of the reason, "" when the pod may still answer
	}{
		"a pod that runs": {pod: answerTestPod(func(*corev1.Pod) {})},
		"no pod":          {want: "no longer exists"},
		"a pod that is being deleted": {
			pod: answerTestPod(func(p *corev1.Pod) {
				p.DeletionTimestamp = &now
				p.Finalizers = []string{"test/finalizer"}
			}),
			want: "is being deleted",
		},
		"a pod with another IP, because it was recreated": {
			pod:  answerTestPod(func(p *corev1.Pod) { p.Status.PodIP = "10.0.0.99" }),
			want: "has the IP 10.0.0.99 now",
		},
		"a pod that has no IP yet is not a different one": {
			pod: answerTestPod(func(p *corev1.Pod) { p.Status.PodIP = "" }),
		},
		"an ephemeral pod whose Redis container was restarted in place": {
			pod: answerTestPod(func(p *corev1.Pod) {
				p.Status.ContainerStatuses[0].RestartCount = 1
			}),
			want: "restart guard keeps Redis stopped",
		},
		"a persistent pod whose Redis container was restarted in place starts Redis again": {
			pod: answerTestPod(func(p *corev1.Pod) {
				p.Annotations = nil
				p.Status.ContainerStatuses[0].RestartCount = 4
			}),
		},
		"a restart of another container is not the Redis one": {
			pod: answerTestPod(func(p *corev1.Pod) {
				p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "sidecar", RestartCount: 2}}
			}),
		},
	} {
		t.Run(name, func(t *testing.T) {
			builder := fake.NewClientBuilder().WithScheme(testScheme)
			if tc.pod != nil {
				builder = builder.WithObjects(tc.pod)
			}

			got, err := WhyPodWillNotAnswer(context.Background(), builder.Build(), "test-cluster", "default",
				"test-cluster-6", "10.0.0.51:6379")

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) {
				t.Errorf("reason %q, want it to contain %q", got, tc.want)
			}
		})
	}
}
