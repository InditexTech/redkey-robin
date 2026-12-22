// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/redis"
	"github.com/inditextech/redkey-robin/internal/upgrade"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// --- Pure function tests ---

func TestFastUpgradeEligible(t *testing.T) {
	cases := []struct {
		name      string
		ephemeral bool
		replicas  int32
		purge     *bool
		want      bool
	}{
		{"ephemeral + no replicas + purge true", true, 0, boolPtr(true), true},
		{"ephemeral + no replicas + purge false", true, 0, boolPtr(false), false},
		{"ephemeral + no replicas + purge nil", true, 0, nil, false},
		{"ephemeral + replicas + purge true", true, 1, boolPtr(true), false},
		{"ephemeral + replicas + purge false", true, 1, boolPtr(false), false},
		{"persistent + no replicas + purge true", false, 0, boolPtr(true), false},
		{"persistent + replicas + purge true", false, 1, boolPtr(true), false},
		{"persistent + no replicas + purge nil", false, 0, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
			cfg.Spec.Ephemeral = tc.ephemeral
			cfg.Spec.ReplicasPerPrimary = tc.replicas
			cfg.Spec.PurgeKeysOnRebalance = tc.purge
			if got := fastUpgradeEligible(cfg); got != tc.want {
				t.Fatalf("fastUpgradeEligible = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestOriginalPrimaries(t *testing.T) {
	cfg := testClusterConfig("")
	cfg.Spec.Primaries = 5
	if got := originalPrimaries(cfg); got != 5 {
		t.Fatalf("originalPrimaries = %d, want 5", got)
	}
}

func TestUpgradeExtraNodes(t *testing.T) {
	cases := []struct {
		name     string
		replicas int32
		want     int32
	}{
		{"no replicas", 0, 1},
		{"1 replica", 1, 2},
		{"2 replicas", 2, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testClusterConfig("")
			cfg.Spec.ReplicasPerPrimary = tc.replicas
			if got := upgradeExtraNodes(cfg); got != tc.want {
				t.Fatalf("upgradeExtraNodes = %d, want %d", got, tc.want)
			}
		})
	}
}

// --- Substatus routing tests ---

func TestHandleUpgrading_SelectsFastUpgrade(t *testing.T) {
	cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
	cfg.Spec.PurgeKeysOnRebalance = boolPtr(true)
	cfg.Spec.Image = "redis:8"
	owner := testOwnerCluster()

	// Create StatefulSet for the template update
	replicas := int32(3)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster",
			Namespace: "default",
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{},
					Annotations: map[string]string{},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "redis",
						Image: "redis:7",
					}},
				},
			},
		},
		Status: appsv1.StatefulSetStatus{ReadyReplicas: 3},
	}

	// Create ConfigMap that UpdateConfigMap will patch
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster",
			Namespace: "default",
		},
		Data: map[string]string{"redis.conf": ""},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(owner, cfg, sts, cm).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).
		Build()

	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())

	schedule, err := cr.handleUpgrading(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Fast upgrade starts by updating template+configmap and deleting pods — should schedule wait
	if schedule != reconcileAfterWaitInterval {
		t.Fatalf("expected reconcileAfterWaitInterval, got %v", schedule)
	}

	// Verify substatus changed to SubstatusFastUpgrading
	var fetched redisv1.RedkeyConfig
	if err := fakeClient.Get(context.Background(), types.NamespacedName{Name: "test-config", Namespace: "default"}, &fetched); err != nil {
		t.Fatalf("failed to get config: %v", err)
	}
	if fetched.Status.Substatus.Status != redisv1.SubstatusFastUpgrading {
		t.Fatalf("expected substatus %s, got %s", redisv1.SubstatusFastUpgrading, fetched.Status.Substatus.Status)
	}
}

func TestHandleUpgrading_SelectsRollingUpgrade(t *testing.T) {
	cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
	cfg.Spec.PurgeKeysOnRebalance = boolPtr(false)
	cfg.Spec.Image = "redis:8"
	owner := testOwnerCluster()

	// Create StatefulSet
	replicas := int32(3)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster",
			Namespace: "default",
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{},
					Annotations: map[string]string{},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "redis",
						Image: "redis:7",
					}},
				},
			},
		},
		Status: appsv1.StatefulSetStatus{ReadyReplicas: 3},
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster",
			Namespace: "default",
		},
		Data: map[string]string{"redis.conf": ""},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(owner, cfg, sts, cm).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).
		Build()

	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())

	schedule, err := cr.handleUpgrading(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Rolling upgrade starts by updating ConfigMap + StatefulSet + scaling up
	if schedule != reconcileAfterWaitInterval {
		t.Fatalf("expected reconcileAfterWaitInterval, got %v", schedule)
	}

	// Verify substatus changed to SubstatusUpgradeScalingUp
	var fetched redisv1.RedkeyConfig
	if err := fakeClient.Get(context.Background(), types.NamespacedName{Name: "test-config", Namespace: "default"}, &fetched); err != nil {
		t.Fatalf("failed to get config: %v", err)
	}
	if fetched.Status.Substatus.Status != redisv1.SubstatusUpgradeScalingUp {
		t.Fatalf("expected substatus %s, got %s", redisv1.SubstatusUpgradeScalingUp, fetched.Status.Substatus.Status)
	}
}

func TestHandleFastUpgrade_WaitReady_NotReady(t *testing.T) {
	cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
	cfg.Spec.PurgeKeysOnRebalance = boolPtr(true)
	cfg.Spec.Primaries = 3
	cfg.Spec.ReplicasPerPrimary = 0
	cfg.Status.Substatus.Status = redisv1.SubstatusFastUpgrading
	owner := testOwnerCluster()

	// StatefulSet with 0 ready replicas
	replicas := int32(3)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster",
			Namespace: "default",
		},
		Spec:   appsv1.StatefulSetSpec{Replicas: &replicas},
		Status: appsv1.StatefulSetStatus{ReadyReplicas: 0},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(owner, cfg, sts).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).
		Build()

	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())

	schedule, err := cr.handleFastUpgradeWaitReady(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileAfterWaitInterval {
		t.Fatalf("expected reconcileAfterWaitInterval while pods not ready, got %v", schedule)
	}
}

func TestHandleFastUpgrade_WaitReady_AllReady(t *testing.T) {
	cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
	cfg.Spec.PurgeKeysOnRebalance = boolPtr(true)
	cfg.Spec.Primaries = 3
	cfg.Spec.ReplicasPerPrimary = 0
	cfg.Status.Substatus.Status = redisv1.SubstatusFastUpgrading
	owner := testOwnerCluster()

	// StatefulSet with 3 ready replicas
	replicas := int32(3)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster",
			Namespace: "default",
		},
		Spec:   appsv1.StatefulSetSpec{Replicas: &replicas},
		Status: appsv1.StatefulSetStatus{ReadyReplicas: 3},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(owner, cfg, sts).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).
		Build()

	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())

	schedule, err := cr.handleFastUpgradeWaitReady(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Should proceed immediately (transition to SubstatusEndingFastUpgrade)
	if schedule != reconcileImmediately {
		t.Fatalf("expected reconcileImmediately when all pods ready, got %v", schedule)
	}

	// Verify substatus
	var fetched redisv1.RedkeyConfig
	if err := fakeClient.Get(context.Background(), types.NamespacedName{Name: "test-config", Namespace: "default"}, &fetched); err != nil {
		t.Fatalf("failed to get config: %v", err)
	}
	if fetched.Status.Substatus.Status != redisv1.SubstatusEndingFastUpgrade {
		t.Fatalf("expected substatus %s, got %s", redisv1.SubstatusEndingFastUpgrade, fetched.Status.Substatus.Status)
	}
}

func TestHandleUpgradeScalingUp_WaitsForPods(t *testing.T) {
	cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
	cfg.Spec.PurgeKeysOnRebalance = boolPtr(false)
	cfg.Spec.Primaries = 3
	cfg.Spec.ReplicasPerPrimary = 0
	cfg.Status.Substatus.Status = redisv1.SubstatusUpgradeScalingUp
	owner := testOwnerCluster()

	// StatefulSet scaled to 4 but only 3 ready
	replicas := int32(4)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster",
			Namespace: "default",
		},
		Spec:   appsv1.StatefulSetSpec{Replicas: &replicas},
		Status: appsv1.StatefulSetStatus{ReadyReplicas: 3},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(owner, cfg, sts).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).
		Build()

	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())

	schedule, err := cr.handleUpgradeScalingUp(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileAfterWaitInterval {
		t.Fatalf("expected reconcileAfterWaitInterval while waiting for extra pods, got %v", schedule)
	}
}

func TestHandleUpgradeScalingDown_WaitsForPods(t *testing.T) {
	cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
	cfg.Spec.PurgeKeysOnRebalance = boolPtr(false)
	cfg.Spec.Primaries = 3
	cfg.Spec.ReplicasPerPrimary = 0
	cfg.Status.Substatus.Status = redisv1.SubstatusUpgradeScalingDown
	owner := testOwnerCluster()

	// StatefulSet with only 2 of 3 pods ready (still scaling down)
	replicas := int32(3)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster",
			Namespace: "default",
		},
		Spec:   appsv1.StatefulSetSpec{Replicas: &replicas},
		Status: appsv1.StatefulSetStatus{ReadyReplicas: 2},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(owner, cfg, sts).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).
		Build()

	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())

	schedule, err := cr.handleUpgradeScalingDown(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Not all pods ready yet, should schedule wait
	if schedule != reconcileAfterWaitInterval {
		t.Fatalf("expected reconcileAfterWaitInterval while pods not ready, got %v", schedule)
	}
}

// A cluster check that does not answer must not hold the reconcile loop: redis-cli connects to every node of the
// gossip table, and a node that a fault has just killed or isolated makes the connect wait for the kernel
// (redkey-robin#220).
func TestHandleUpgradeScalingDown_ClusterCheckIsBounded(t *testing.T) {
	cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
	cfg.Spec.PurgeKeysOnRebalance = boolPtr(false)
	cfg.Spec.Primaries = 3
	cfg.Spec.ReplicasPerPrimary = 0
	cfg.Status.Substatus.Status = redisv1.SubstatusUpgradeScalingDown

	replicas := int32(3)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "default"},
		Spec:       appsv1.StatefulSetSpec{Replicas: &replicas},
		Status:     appsv1.StatefulSetStatus{ReadyReplicas: 3},
	}
	objs := make([]client.Object, 0, 6)
	objs = append(objs, testOwnerCluster(), cfg, sts)
	for o := range 3 {
		pod := upgradePod(o, "test-cluster-new")
		// Nothing listens on the Redis port of the loopback, so the healing that precedes the check fails at once.
		pod.Status.PodIP = "127.0.0.1"
		objs = append(objs, pod)
	}
	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(objs...).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).
		Build()

	rc := config.NewRuntimeConfig()
	rc.SetFromRobinConfig(&redisv1.RobinConfig{
		Cluster: &redisv1.RobinConfigCluster{ClusterCommandTimeoutSeconds: intPtr(1)},
	})
	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", rc)

	var checked atomic.Bool
	original := redis.ExportNewRedisCLICommand()
	redis.SetNewRedisCLICommand(func(ctx context.Context, args []string, env map[string]string) *redis.RedisCLICommand {
		checked.Store(true)
		return redis.NewCLICommandExported(ctx, "sh", []string{"-c", "exec sleep 60"}, env)
	})
	defer redis.SetNewRedisCLICommand(original)

	// The deadline of the cycle is far above the bound of the check, so only the bound can end the check early.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	start := time.Now()
	schedule, err := cr.handleUpgradeScalingDown(ctx, cfg)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !checked.Load() {
		t.Fatal("the phase did not reach the cluster check")
	}
	if schedule != reconcileAfterWaitInterval {
		t.Fatalf("expected reconcileAfterWaitInterval after a check that did not answer, got %v", schedule)
	}
	if elapsed > 10*time.Second {
		t.Fatalf("the cluster check held the cycle for %v, it must end at the cluster command timeout (1s)", elapsed)
	}
}

// --- Rolling upgrade substatus routing ---

func TestRollingUpgradeSubstatusRouting(t *testing.T) {
	cases := []struct {
		name      string
		substatus string
	}{
		{"scaling up", redisv1.SubstatusUpgradeScalingUp},
		{"syncing replicas", upgrade.SubstatusSyncingReplicas},
		{"failing over", upgrade.SubstatusFailingOver},
		{"rolling update", redisv1.SubstatusUpgradeRollingUpdate},
		{"releasing extra nodes", upgrade.SubstatusReleasingExtraNodes},
		{"scaling down", redisv1.SubstatusUpgradeScalingDown},
		{"legacy draining node", redisv1.SubstatusUpgradeResharding},
		{"legacy moving last slots", redisv1.SubstatusUpgradeEnding},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
			cfg.Spec.PurgeKeysOnRebalance = boolPtr(false)
			cfg.Spec.Primaries = 3
			cfg.Spec.ReplicasPerPrimary = 0
			cfg.Status.Substatus.Status = tc.substatus
			cfg.Status.Substatus.UpgradingPartition = 2
			owner := testOwnerCluster()

			replicas := int32(4)
			sts := &appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-cluster",
					Namespace: "default",
				},
				Spec:   appsv1.StatefulSetSpec{Replicas: &replicas},
				Status: appsv1.StatefulSetStatus{ReadyReplicas: 3},
			}

			fakeClient := fake.NewClientBuilder().
				WithScheme(clusterTestScheme).
				WithObjects(owner, cfg, sts).
				WithStatusSubresource(&redisv1.RedkeyConfig{}).
				Build()

			cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())

			// Should not panic; expected to return error or wait (no real Redis nodes)
			_, _ = cr.handleRollingUpgrade(context.Background(), cfg)
		})
	}
}

// upgradePod builds a Ready pod at the given ordinal carrying the given controller-revision-hash.
func upgradePod(ordinal int, revision string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("test-cluster-%d", ordinal),
			Namespace: "default",
			Labels: map[string]string{
				"redkey.inditex.dev/cluster":   "test-cluster",
				"redkey.inditex.dev/component": "redis",
				"controller-revision-hash":     revision,
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "redis", Image: "redis:8"}}},
		Status: corev1.PodStatus{
			PodIP:      fmt.Sprintf("10.0.0.%d", ordinal+1),
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

// TestRollingUpgradeLegacySubstatusStops verifies that an upgrade left by an older Robin, which
// migrates slots and keeps no step record, is not touched: no pod is deleted and the substatus is
// kept so the previous Robin can finish it.
func TestRollingUpgradeLegacySubstatusStops(t *testing.T) {
	for _, substatus := range []string{
		redisv1.SubstatusUpgradeResharding, redisv1.SubstatusUpgradeEnding, redisv1.SubstatusUpgradeRollingUpdate,
	} {
		t.Run(substatus, func(t *testing.T) {
			cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
			cfg.Spec.PurgeKeysOnRebalance = boolPtr(false)
			cfg.Spec.Primaries = 3
			cfg.Status.Substatus.Status = substatus
			cfg.Status.Substatus.UpgradingPartition = 1
			oldPod := upgradePod(1, "test-cluster-old")
			replicas := int32(4)
			sts := &appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "default"},
				Spec:       appsv1.StatefulSetSpec{Replicas: &replicas},
				Status:     appsv1.StatefulSetStatus{UpdateRevision: "test-cluster-new"},
			}
			fakeClient := fake.NewClientBuilder().
				WithScheme(clusterTestScheme).
				WithObjects(testOwnerCluster(), cfg, sts, oldPod).
				WithStatusSubresource(&redisv1.RedkeyConfig{}).
				Build()
			cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())

			schedule, err := cr.handleRollingUpgrade(context.Background(), cfg)
			if err != nil || schedule != reconcileAfterInterval {
				t.Fatalf("expected a stop with reconcileAfterInterval, got %v, %v", schedule, err)
			}
			var fetched corev1.Pod
			if err := fakeClient.Get(context.Background(),
				types.NamespacedName{Name: "test-cluster-1", Namespace: "default"}, &fetched); err != nil {
				t.Fatalf("legacy upgrade must not delete pods: %v", err)
			}
			if cfg.Status.Substatus.Status != substatus {
				t.Fatalf("substatus changed to %q", cfg.Status.Substatus.Status)
			}
		})
	}
}

// TestUpgradeEnvPods verifies the Kubernetes view the engine receives: every ordinal of the upgrade
// is listed, missing pods are reported as such and the revision decides whether a pod is current.
func TestUpgradeEnvPods(t *testing.T) {
	cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
	cfg.Spec.Primaries = 2
	cfg.Spec.ReplicasPerPrimary = 1
	replicas := int32(6)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "default", Generation: 2},
		Spec:       appsv1.StatefulSetSpec{Replicas: &replicas},
		Status:     appsv1.StatefulSetStatus{UpdateRevision: "test-cluster-new", ObservedGeneration: 2},
	}
	oom := upgradePod(1, "test-cluster-old")
	oom.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "redis", LastTerminationState: corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled"}}}}
	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(testOwnerCluster(), cfg, sts, upgradePod(0, "test-cluster-old"), oom, upgradePod(4, "test-cluster-new")).
		Build()
	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())

	pods, err := (&upgradeEnv{cr: cr, config: cfg}).Pods(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(pods) != 6 {
		t.Fatalf("got %d pods, want 6 (4 regular + 2 extra)", len(pods))
	}
	if !pods[0].Exists || pods[0].Current || pods[0].Addr != "10.0.0.1:6379" {
		t.Errorf("pod 0: %+v", pods[0])
	}
	if !pods[1].OOMKilled {
		t.Errorf("pod 1 should report the OOM kill: %+v", pods[1])
	}
	if !pods[4].Current {
		t.Errorf("pod 4 runs the update revision: %+v", pods[4])
	}
	if pods[5].Exists {
		t.Errorf("pod 5 does not exist: %+v", pods[5])
	}
}

// TestUpgradeEnvRecord verifies the record round trip through the ConfigMap, owned by the Redkey.
func TestUpgradeEnvRecord(t *testing.T) {
	cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(testOwnerCluster(), cfg).
		Build()
	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())
	env := &upgradeEnv{cr: cr, config: cfg}
	ctx := context.Background()

	if rec, err := env.LoadRecord(ctx); err != nil || rec != nil {
		t.Fatalf("expected no record, got %+v, %v", rec, err)
	}
	for _, step := range []int{2, 1} {
		rec := &upgrade.Record{Version: upgrade.RecordVersion, Config: cfg.Name, ConfigUID: "uid",
			Phase: upgrade.PhaseTransfer, Step: step, Source: []int{step}, Destination: []int{6}}
		if err := env.SaveRecord(ctx, rec); err != nil {
			t.Fatal(err)
		}
		got, err := env.LoadRecord(ctx)
		if err != nil || got == nil || got.Step != step || got.Source[0] != step {
			t.Fatalf("loaded %+v, %v", got, err)
		}
	}
	var cm corev1.ConfigMap
	if err := fakeClient.Get(ctx, types.NamespacedName{Name: "test-cluster-upgrade-state", Namespace: "default"}, &cm); err != nil {
		t.Fatal(err)
	}
	if len(cm.OwnerReferences) != 1 || cm.OwnerReferences[0].Kind != "Redkey" {
		t.Fatalf("record must be owned by the Redkey: %+v", cm.OwnerReferences)
	}
	if err := env.DeleteRecord(ctx); err != nil {
		t.Fatal(err)
	}
	if rec, err := env.LoadRecord(ctx); err != nil || rec != nil {
		t.Fatalf("expected the record to be deleted, got %+v, %v", rec, err)
	}
}
