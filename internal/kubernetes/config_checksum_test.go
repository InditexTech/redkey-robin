// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// checksumPod is a pod of the cluster whose template carried the given config checksum ("" for none).
func checksumPod(ordinal int, checksum string, terminating bool) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: fmt.Sprintf("test-cluster-%d", ordinal), Namespace: "default", Labels: clusterLabels("test-cluster"),
	}}
	if checksum != "" {
		pod.Annotations = map[string]string{ConfigChecksumAnnotation: checksum}
	}
	if terminating {
		now := metav1.Now()
		pod.DeletionTimestamp = &now
		pod.Finalizers = []string{"test/finalizer"}
	}
	return pod
}

// redkey-robin#155: the template that the undo of an upgrade restores has to be the one the pods run, and a cluster
// that was never upgraded has no config checksum in it.
func TestUpdateStatefulSetTemplate_AnEmptyChecksumRemovesTheAnnotation(t *testing.T) {
	owner, config := testOwner(), testConfig()
	fakeClient := createClusterStatefulSet(t, config, owner)

	if err := UpdateStatefulSetTemplate(context.Background(), fakeClient, "test-cluster", "default", config, owner, "checksum-1"); err != nil {
		t.Fatal(err)
	}
	if got := getStatefulSet(t, fakeClient).Spec.Template.Annotations[ConfigChecksumAnnotation]; got != "checksum-1" {
		t.Fatalf("the checksum is %q, want checksum-1", got)
	}

	if err := UpdateStatefulSetTemplate(context.Background(), fakeClient, "test-cluster", "default", config, owner, ""); err != nil {
		t.Fatal(err)
	}
	if got, ok := getStatefulSet(t, fakeClient).Spec.Template.Annotations[ConfigChecksumAnnotation]; ok {
		t.Errorf("the checksum %q is still in the template, want it removed", got)
	}
}

func TestRegularPodsConfigChecksum(t *testing.T) {
	for _, tt := range []struct {
		name      string
		pods      []*corev1.Pod
		want      string
		wantFound bool
	}{
		{"no pods", nil, "", false},
		{"a cluster that was never upgraded", []*corev1.Pod{checksumPod(0, "", false), checksumPod(1, "", false)}, "", true},
		{"pods from an upgrade", []*corev1.Pod{checksumPod(0, "old", false), checksumPod(1, "old", false)}, "old", true},
		{"the extra pods run the template of the upgrade", []*corev1.Pod{
			checksumPod(0, "old", false), checksumPod(1, "old", false), checksumPod(2, "new", false), checksumPod(3, "new", false),
		}, "old", true},
		{"a regular pod recreated by the stuck upgrade", []*corev1.Pod{
			checksumPod(0, "new", false), checksumPod(1, "old", false),
		}, "new", true},
		{"a pod that is going away does not count", []*corev1.Pod{
			checksumPod(0, "old", true), checksumPod(1, "new", false),
		}, "new", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var objs []client.Object
			for _, pod := range tt.pods {
				objs = append(objs, pod)
			}
			c := fake.NewClientBuilder().WithScheme(testScheme).WithObjects(objs...).Build()

			// Two regular pods: ordinals 0 and 1 (the rest of the pods of a test are extra).
			got, found, err := RegularPodsConfigChecksum(context.Background(), c, "test-cluster", "default", 2)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want || found != tt.wantFound {
				t.Errorf("RegularPodsConfigChecksum = %q, %v, want %q, %v", got, found, tt.want, tt.wantFound)
			}
		})
	}
}

func TestRegularPodsConfigChecksum_MostCommonWinsAndTheLowestOrdinalBreaksATie(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(testScheme).WithObjects(
		checksumPod(0, "a", false), checksumPod(1, "b", false), checksumPod(2, "b", false), checksumPod(3, "a", false),
	).Build()
	got, _, err := RegularPodsConfigChecksum(context.Background(), c, "test-cluster", "default", 4)
	if err != nil || got != "a" {
		t.Errorf("tie: got %q, %v, want a (the checksum of pod 0)", got, err)
	}

	c = fake.NewClientBuilder().WithScheme(testScheme).WithObjects(
		checksumPod(0, "a", false), checksumPod(1, "b", false), checksumPod(2, "b", false),
	).Build()
	got, _, err = RegularPodsConfigChecksum(context.Background(), c, "test-cluster", "default", 3)
	if err != nil || got != "b" {
		t.Errorf("majority: got %q, %v, want b", got, err)
	}
}
