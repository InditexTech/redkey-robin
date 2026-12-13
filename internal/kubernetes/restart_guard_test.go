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
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
)

func TestBuildStatefulSet_EphemeralClusterStartsRedisThroughTheRestartGuard(t *testing.T) {
	sts := buildStatefulSet("test-cluster", "default", testConfig(), testOwner())
	pod := sts.Spec.Template

	if pod.Annotations[RestartGuardAnnotation] != "true" {
		t.Errorf("the pods of an ephemeral cluster must carry %s, got %v", RestartGuardAnnotation, pod.Annotations)
	}
	c := pod.Spec.Containers[0]
	if len(c.Command) != 3 || c.Command[0] != "sh" || c.Command[1] != "-c" ||
		!strings.Contains(c.Command[2], "exec redis-server /conf/redis.conf") ||
		!strings.Contains(c.Command[2], restartGuardDir+"/started") {
		t.Errorf("the container must start Redis through the guard, got %v", c.Command)
	}
	var mounted bool
	for _, m := range c.VolumeMounts {
		mounted = mounted || (m.Name == restartGuardVolume && m.MountPath == restartGuardDir)
	}
	var volume *corev1.Volume
	for i := range pod.Spec.Volumes {
		if pod.Spec.Volumes[i].Name == restartGuardVolume {
			volume = &pod.Spec.Volumes[i]
		}
	}
	if !mounted || volume == nil || volume.EmptyDir == nil || volume.EmptyDir.Medium != "" {
		t.Errorf("the guard needs an emptyDir on disk (a memory one would not survive a node reboot): mounted=%v volume=%+v",
			mounted, volume)
	}
}

func TestBuildStatefulSet_PersistentAndStandaloneClustersAreNotGuarded(t *testing.T) {
	persistent := testConfig()
	persistent.Spec.Ephemeral = false
	persistent.Spec.Storage = "1Gi"

	for name, config := range map[string]*redisv1.RedkeyConfig{
		"persistent": persistent,
		"standalone": standaloneConfig(),
	} {
		pod := buildStatefulSet("test-cluster", "default", config, testOwner()).Spec.Template
		command := pod.Spec.Containers[0].Command
		if len(command) != 2 || command[0] != "redis-server" || command[1] != "/conf/redis.conf" {
			t.Errorf("%s: the container must run redis-server directly, got %v", name, command)
		}
		if _, guarded := pod.Annotations[RestartGuardAnnotation]; guarded {
			t.Errorf("%s: the pods must not carry %s", name, RestartGuardAnnotation)
		}
	}
}

func guardedPod(name string, restarts int32, annotated bool) corev1.Pod {
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default", UID: types.UID("uid-" + name),
			Labels: clusterLabels("test-cluster"),
		},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{
			{Name: "redis", RestartCount: restarts},
		}},
	}
	if annotated {
		pod.Annotations = map[string]string{RestartGuardAnnotation: "true"}
	}
	return pod
}

func TestRestartedGuardedPods(t *testing.T) {
	terminating := guardedPod("test-cluster-3", 1, true)
	now := metav1.Now()
	terminating.DeletionTimestamp = &now
	other := guardedPod("test-cluster-4", 2, true)
	other.Status.ContainerStatuses[0].Name = "sidecar"

	pods := []corev1.Pod{
		guardedPod("test-cluster-0", 0, true),  // never restarted
		guardedPod("test-cluster-1", 1, true),  // restarted: the guard did not start Redis
		guardedPod("test-cluster-2", 3, false), // restarted, but before the guard: Redis runs again
		terminating,                            // already being deleted
		other,                                  // another container restarted
	}
	got := restartedGuardedPods(pods)
	if len(got) != 1 || got[0].Name != "test-cluster-1" {
		names := make([]string, 0, len(got))
		for _, p := range got {
			names = append(names, p.Name)
		}
		t.Fatalf("only the guarded pod whose Redis container restarted must be recreated, got %v", names)
	}
}

func TestRecreateRestartedPodsDeletesOnlyThoseAndOnlyIfTheyAreTheSamePod(t *testing.T) {
	restarted := guardedPod("test-cluster-1", 1, true)
	healthy := guardedPod("test-cluster-0", 0, true)
	older := guardedPod("test-cluster-2", 5, false)
	c := fake.NewClientBuilder().WithScheme(testScheme).WithObjects(&restarted, &healthy, &older).Build()

	deleted, err := RecreateRestartedPods(context.Background(), c, "test-cluster", "default")
	if err != nil {
		t.Fatal(err)
	}
	if len(deleted) != 1 || deleted[0] != "test-cluster-1" {
		t.Fatalf("deleted %v, want only test-cluster-1", deleted)
	}
	for _, name := range []string{"test-cluster-0", "test-cluster-2"} {
		if err := c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: name}, &corev1.Pod{}); err != nil {
			t.Errorf("%s must not be deleted: %v", name, err)
		}
	}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "test-cluster-1"}, &corev1.Pod{}); err == nil {
		t.Error("test-cluster-1 must be deleted")
	}

	// Nothing left to recreate: a second pass is a no-op.
	if deleted, err = RecreateRestartedPods(context.Background(), c, "test-cluster", "default"); err != nil || len(deleted) != 0 {
		t.Fatalf("second pass: %v, %v", deleted, err)
	}
}
