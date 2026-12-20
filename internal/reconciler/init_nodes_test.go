// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"strings"
	"testing"
	"time"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// A pod that is being deleted has an address that is about to stop answering and its replacement has another one,
// so the nodes are not initialized from it: waiting for it took the retries of Init, about 90 s, in a scale-down
// in which Robin had recreated a pod (redkey-robin#132). The address is one that nothing answers; the context ends
// the test if a helper dials it.
func TestInitNodes_DoNotWaitForAPodThatIsBeingDeleted(t *testing.T) {
	now := metav1.Now()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-cluster-0", Namespace: "default",
			Labels:            map[string]string{kubernetes.ClusterLabel: "test-cluster", kubernetes.ComponentLabel: kubernetes.ComponentRedis},
			DeletionTimestamp: &now,
			Finalizers:        []string{"test/keep"}, // the fake client does not keep a deleted object without one
		},
		Status: corev1.PodStatus{PodIP: "192.0.2.1"},
	}
	cr := NewClusterReconciler(fake.NewClientBuilder().WithScheme(clusterTestScheme).WithObjects(pod).Build(),
		"test-cluster", "default", config.NewRuntimeConfig())
	cfg := &redisv1.RedkeyConfig{Spec: redisv1.RedkeyConfigSpec{Primaries: 1}}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	nodes, err := cr.initAllNodes(ctx, "")
	if err != nil || len(nodes) != 0 {
		t.Fatalf("a scale-down leaves out the pod that is being deleted: got %d nodes and error %v", len(nodes), err)
	}
	for name, init := range map[string]func() error{
		"cluster": func() error { _, err := cr.initNodes(ctx, cfg, ""); return err },
		"upgrade": func() error { _, err := cr.initNodesWithCount(ctx, 1, ""); return err },
	} {
		if err := init(); err == nil || !strings.Contains(err.Error(), "not found or has no IP") {
			t.Errorf("%s: a pod that is being deleted is a pod that is not there yet, got %v", name, err)
		}
	}
}

// redkey-robin#150: the nodes that forget a node are the ones that can be talked to, and each call is bounded. The
// address of a pod that is being deleted stops answering, and a call to it waited for the dial timeouts of the client,
// 15 s or more. It is an address that nothing answers; the context ends the test if the helper dials it.
func TestForgetNodeFromAll_DoesNotWaitForAPodThatIsBeingDeleted(t *testing.T) {
	now := metav1.Now()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-cluster-0", Namespace: "default",
			Labels:            map[string]string{kubernetes.ClusterLabel: "test-cluster", kubernetes.ComponentLabel: kubernetes.ComponentRedis},
			DeletionTimestamp: &now,
			Finalizers:        []string{"test/keep"},
		},
		Status: corev1.PodStatus{PodIP: "192.0.2.1"},
	}
	cr := NewClusterReconciler(fake.NewClientBuilder().WithScheme(clusterTestScheme).WithObjects(pod).Build(),
		"test-cluster", "default", config.NewRuntimeConfig())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()

	if err := cr.forgetNodeFromAll(ctx, "4f3c", "", 1); err != nil {
		t.Fatalf("a pod that is being deleted is not one of the members that forget the node: got %v", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("took %v, want no call to the pod that is being deleted", took)
	}
}
