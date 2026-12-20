// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
)

func forcedConfig(name string, seq int, phase string) *redisv1.RedkeyConfig {
	cfg := makeConfigWithLabels(name, seq, phase, 3, 1)
	cfg.Annotations = map[string]string{redisv1.ConfigForcedAnnotation: redisv1.ConfigMarkValue}
	return cfg
}

// stuckUpgrade is a Rolling N+1 upgrade of 3 primaries with 1 replica (6 pods, 2 of them extra) to a bad image.
func stuckUpgrade(substatus string) *redisv1.RedkeyConfig {
	cfg := makeConfigWithLabels("test-cluster-2", 2, redisv1.ConfigPhaseInProgress, 3, 1)
	cfg.Spec.Image = "redis:bad"
	cfg.Status.Status = redisv1.ClusterStatusUpgrading
	cfg.Status.Substatus.Status = substatus
	return cfg
}

func appliedConfig() *redisv1.RedkeyConfig {
	cfg := makeConfigWithLabels("test-cluster-1", 1, redisv1.ConfigPhaseApplied, 3, 1)
	cfg.Status.Status = redisv1.ClusterStatusReady
	return cfg
}

// upgradeCluster is what the upgrade left: the StatefulSet with the template of the bad image and the extra pods, the
// ConfigMap, and the pods, of which the extra ones (ordinals 6 and 7) are Ready or not.
func upgradeCluster(replicas int32, extraReady bool) []client.Object {
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "default"},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{}, Annotations: map[string]string{}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "redis", Image: "redis:bad"}}},
			},
		},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "default"},
		Data:       map[string]string{"redis.conf": "bad"},
	}
	objs := make([]client.Object, 0, 10)
	objs = append(objs, sts, cm)
	for _, name := range []string{"test-cluster-0", "test-cluster-1", "test-cluster-2", "test-cluster-3", "test-cluster-4", "test-cluster-5"} {
		objs = append(objs, progressPod(name, true, ""))
	}
	for _, name := range []string{"test-cluster-6", "test-cluster-7"} {
		objs = append(objs, progressPod(name, extraReady, "ImagePullBackOff"))
	}
	return objs
}

func TestForcedConfigAhead(t *testing.T) {
	with := func(mutate func(configs []redisv1.RedkeyConfig)) []redisv1.RedkeyConfig {
		configs := []redisv1.RedkeyConfig{
			*appliedConfig(), *stuckUpgrade(redisv1.SubstatusUpgradeScalingUp),
			*makeConfigWithLabels("test-cluster-3", 3, redisv1.ConfigPhasePending, 3, 1),
			*forcedConfig("test-cluster-4", 4, redisv1.ConfigPhasePending),
		}
		mutate(configs)
		return configs
	}

	t.Run("the last forced configuration replaces the one in progress and those that have not started", func(t *testing.T) {
		configs := with(func([]redisv1.RedkeyConfig) {})

		forced, replaced := forcedConfigAhead(configs, &configs[1])

		if forced == nil || forced.Name != "test-cluster-4" {
			t.Fatalf("forced = %v, want test-cluster-4", forced)
		}
		if got := configNames(replaced); len(got) != 2 || got[0] != "test-cluster-2" || got[1] != "test-cluster-3" {
			t.Errorf("replaced = %v, want [test-cluster-2 test-cluster-3]", got)
		}
	})

	for name, mutate := range map[string]func([]redisv1.RedkeyConfig){
		"no configuration is forced": func(c []redisv1.RedkeyConfig) { c[3].Annotations = nil },
		"the mark is not true": func(c []redisv1.RedkeyConfig) {
			c[3].Annotations = map[string]string{redisv1.ConfigForcedAnnotation: "false"}
		},
		"the forced configuration was applied": func(c []redisv1.RedkeyConfig) {
			c[3].Status.ConfigPhase = redisv1.ConfigPhaseApplied
		},
	} {
		t.Run(name, func(t *testing.T) {
			configs := with(mutate)
			if forced, _ := forcedConfigAhead(configs, &configs[1]); forced != nil {
				t.Errorf("forced = %s, want none", forced.Name)
			}
		})
	}

	t.Run("only an InProgress configuration is replaced", func(t *testing.T) {
		configs := with(func(c []redisv1.RedkeyConfig) { c[1].Status.ConfigPhase = redisv1.ConfigPhasePending })
		if forced, _ := forcedConfigAhead(configs, &configs[1]); forced != nil {
			t.Errorf("forced = %s, want none: a Pending configuration is applied in its order", forced.Name)
		}
	})

	t.Run("a forced configuration behind the selected one is not looked for before it", func(t *testing.T) {
		configs := with(func(c []redisv1.RedkeyConfig) { c[2].Annotations = c[3].Annotations; c[3].Annotations = nil })
		forced, replaced := forcedConfigAhead(configs, &configs[1])
		if forced == nil || forced.Name != "test-cluster-3" || len(replaced) != 1 {
			t.Errorf("forced = %v, replaced = %v, want test-cluster-3 replacing only the one in progress", forced, configNames(replaced))
		}
	})
}

func TestCanAbandonUpgrade(t *testing.T) {
	for name, tc := range map[string]struct {
		stuck      func(*redisv1.RedkeyConfig)
		previous   bool
		replicas   int32
		extraReady bool
		record     bool
		want       bool
		reason     string
	}{
		"adding the extra pods, which cannot start": {previous: true, replicas: 8, want: true},
		"the upgrade has not scaled the StatefulSet yet": {
			previous: true, replicas: 6, want: true,
			stuck: func(c *redisv1.RedkeyConfig) { c.Status.Substatus.Status = "" },
		},
		"the extra pods are Ready": {
			previous: true, replicas: 8, extraReady: true, want: false, reason: "extra pods are Ready",
		},
		"shards are being moved": {
			previous: true, replicas: 8, want: false, reason: "already started to move shards (SyncingReplicas)",
			stuck: func(c *redisv1.RedkeyConfig) { c.Status.Substatus.Status = "SyncingReplicas" },
		},
		"a step was recorded": {previous: true, replicas: 8, record: true, want: false, reason: "recorded steps"},
		"it is a scale-up": {
			previous: true, replicas: 8, want: false, reason: "only an upgrade can be replaced and this operation is ScalingUp",
			stuck: func(c *redisv1.RedkeyConfig) { c.Status.Status = redisv1.ClusterStatusScalingUp },
		},
		"it is a fast upgrade": {
			previous: true, replicas: 8, want: false, reason: "fast upgrade",
			stuck: func(c *redisv1.RedkeyConfig) {
				c.Spec.ReplicasPerPrimary = 0
				c.Spec.PurgeKeysOnRebalance = boolPtr(true)
			},
		},
		"there is nothing to go back to": {previous: false, replicas: 8, want: false, reason: "no applied configuration"},
		"the topology changed": {
			previous: true, replicas: 8, want: false, reason: "topology differs",
			stuck: func(c *redisv1.RedkeyConfig) { c.Spec.Primaries = 4 },
		},
		"the StatefulSet has an unexpected size": {previous: true, replicas: 10, want: false, reason: "the StatefulSet has 10 pods"},
	} {
		t.Run(name, func(t *testing.T) {
			stuck := stuckUpgrade(redisv1.SubstatusUpgradeScalingUp)
			if tc.stuck != nil {
				tc.stuck(stuck)
			}
			objs := append(upgradeCluster(tc.replicas, tc.extraReady), testRedkey())
			if tc.record {
				objs = append(objs, &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: kubernetes.UpgradeStateName("test-cluster"), Namespace: "default"},
					Data:       map[string]string{"state": "{}"},
				})
			}
			r := newTestReconciler(objs...)
			var previous *redisv1.RedkeyConfig
			if tc.previous {
				previous = appliedConfig()
			}

			got, reason, err := r.clusterReconciler.canAbandonUpgrade(context.Background(), stuck, previous)

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want || (tc.reason != "" && !strings.Contains(reason, tc.reason)) || (tc.want && reason != "") {
				t.Errorf("canAbandonUpgrade = %v, %q; want %v, reason with %q", got, reason, tc.want, tc.reason)
			}
		})
	}
}

func selectedConfig(t *testing.T, r *Reconciler) (previous, target *redisv1.RedkeyConfig) {
	t.Helper()
	previous, target, forceScaleToZero, err := r.selectConfig(context.Background())
	if err != nil {
		t.Fatalf("selectConfig: %v", err)
	}
	if forceScaleToZero {
		t.Fatal("selectConfig took the scale-to-zero path")
	}
	return previous, target
}

func TestSelectConfig_AForcedConfigurationReplacesAnUpgradeThatCannotStart(t *testing.T) {
	correction := forcedConfig("test-cluster-3", 3, redisv1.ConfigPhasePending)
	objs := append(upgradeCluster(8, false), appliedConfig(), stuckUpgrade(redisv1.SubstatusUpgradeScalingUp), correction,
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: kubernetes.UpgradeStateName("test-cluster"), Namespace: "default"},
			Data:       map[string]string{"state": ""},
		})
	r := newTestReconciler(objs...)
	r.forcedBlocked = forcedBlock{config: "old", reason: "old"}

	previous, target := selectedConfig(t, r)

	if target == nil || target.Name != "test-cluster-3" || previous == nil || previous.Name != "test-cluster-1" {
		t.Fatalf("selected %v after %v, want the forced test-cluster-3 after the applied test-cluster-1", target, previous)
	}
	if got := storedConfig(t, r, "test-cluster-2").Status.ConfigPhase; got != redisv1.ConfigPhaseSuperseded {
		t.Errorf("the upgrade that cannot start is %s, want Superseded", got)
	}
	if got := storedConfig(t, r, "test-cluster-3").Status.ConfigPhase; got != redisv1.ConfigPhasePending {
		t.Errorf("the forced configuration is %s, want it to be applied by the usual flow (Pending)", got)
	}
	if r.forcedBlocked != (forcedBlock{}) {
		t.Errorf("forcedBlocked = %+v, want it cleared", r.forcedBlocked)
	}

	sts := &appsv1.StatefulSet{}
	if err := r.client.Get(context.Background(), types.NamespacedName{Name: "test-cluster", Namespace: "default"}, sts); err != nil {
		t.Fatal(err)
	}
	if *sts.Spec.Replicas != 6 {
		t.Errorf("the StatefulSet has %d pods, want the 6 of the applied configuration", *sts.Spec.Replicas)
	}
	if image := sts.Spec.Template.Spec.Containers[0].Image; image != "redis:7" {
		t.Errorf("the template has the image %s, want the one of the applied configuration", image)
	}
	if state, err := kubernetes.GetUpgradeState(context.Background(), r.client, "test-cluster", "default"); err != nil || state != "" {
		t.Errorf("upgrade state = %q, %v, want it deleted", state, err)
	}
	cm := &corev1.ConfigMap{}
	if err := r.client.Get(context.Background(), types.NamespacedName{Name: "test-cluster", Namespace: "default"}, cm); err != nil {
		t.Fatal(err)
	}
	if cm.Data["redis.conf"] == "bad" {
		t.Error("the ConfigMap still has the configuration of the upgrade")
	}
}

func TestSelectConfig_AForcedConfigurationWaitsWhenTheUpgradeHasMovedShards(t *testing.T) {
	objs := append(upgradeCluster(8, true), appliedConfig(), stuckUpgrade("SyncingReplicas"),
		forcedConfig("test-cluster-3", 3, redisv1.ConfigPhasePending))
	r := newTestReconciler(objs...)

	_, target := selectedConfig(t, r)

	if target == nil || target.Name != "test-cluster-2" {
		t.Fatalf("selected %v, want the upgrade in progress to keep going", target)
	}
	if got := storedConfig(t, r, "test-cluster-2").Status.ConfigPhase; got != redisv1.ConfigPhaseInProgress {
		t.Errorf("the upgrade is %s, want it untouched", got)
	}
	want := forcedBlock{config: "test-cluster-3", reason: "the upgrade has already started to move shards (SyncingReplicas)"}
	if r.forcedBlocked != want {
		t.Errorf("forcedBlocked = %+v, want %+v", r.forcedBlocked, want)
	}
	sts := &appsv1.StatefulSet{}
	if err := r.client.Get(context.Background(), types.NamespacedName{Name: "test-cluster", Namespace: "default"}, sts); err != nil {
		t.Fatal(err)
	}
	if *sts.Spec.Replicas != 8 || sts.Spec.Template.Spec.Containers[0].Image != "redis:bad" {
		t.Errorf("the cluster was touched: %d pods, image %s", *sts.Spec.Replicas, sts.Spec.Template.Spec.Containers[0].Image)
	}
}

func TestSelectConfig_AConfigurationThatIsNotForcedStaysBehindTheOneInProgress(t *testing.T) {
	objs := append(upgradeCluster(8, false), appliedConfig(), stuckUpgrade(redisv1.SubstatusUpgradeScalingUp),
		makeConfigWithLabels("test-cluster-3", 3, redisv1.ConfigPhasePending, 3, 1))
	r := newTestReconciler(objs...)

	_, target := selectedConfig(t, r)

	if target == nil || target.Name != "test-cluster-2" {
		t.Fatalf("selected %v, want the config in progress: without the mark nothing is replaced", target)
	}
	if got := storedConfig(t, r, "test-cluster-2").Status.ConfigPhase; got != redisv1.ConfigPhaseInProgress {
		t.Errorf("the upgrade is %s, want it untouched", got)
	}
}

func TestAbandonUpgradeIsIdempotent(t *testing.T) {
	r := newTestReconciler(append(upgradeCluster(8, false), testRedkey())...)
	stuck := stuckUpgrade(redisv1.SubstatusUpgradeScalingUp)

	for i := range 2 {
		if err := r.clusterReconciler.abandonUpgrade(context.Background(), stuck, appliedConfig()); err != nil {
			t.Fatalf("attempt %d: %v", i+1, err)
		}
	}

	replicas, err := kubernetes.GetStatefulSetReplicas(context.Background(), r.client, "test-cluster", "default")
	if err != nil || replicas != 6 {
		t.Errorf("replicas = %d, %v, want 6", replicas, err)
	}
}

// redkey-robin#155: the undo puts the pod template back as the regular pods run it. The config-checksum annotation of the
// applied configuration is only the same when an upgrade created the pods: a cluster that was never upgraded has none
// (its template would otherwise get a revision that no pod runs), and one that was upgraded has the checksum of that
// upgrade.
func TestAbandonUpgradeRestoresTheTemplateTheRegularPodsRun(t *testing.T) {
	for _, tt := range []struct {
		name         string
		podChecksum  string
		wantChecksum string
	}{
		{"a cluster that was never upgraded", "", ""},
		{"a cluster that was upgraded", "9f2c1d0a77b3e514", "9f2c1d0a77b3e514"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			objs := upgradeCluster(8, false)
			for _, obj := range objs {
				if pod, ok := obj.(*corev1.Pod); ok && tt.podChecksum != "" && pod.Name < "test-cluster-6" {
					pod.Annotations = map[string]string{kubernetes.ConfigChecksumAnnotation: tt.podChecksum}
				}
			}
			r := newTestReconciler(append(objs, testRedkey())...)

			if err := r.clusterReconciler.abandonUpgrade(context.Background(), stuckUpgrade(redisv1.SubstatusUpgradeScalingUp),
				appliedConfig()); err != nil {
				t.Fatal(err)
			}

			sts := &appsv1.StatefulSet{}
			if err := r.client.Get(context.Background(), types.NamespacedName{Name: "test-cluster", Namespace: "default"}, sts); err != nil {
				t.Fatal(err)
			}
			got, present := sts.Spec.Template.Annotations[kubernetes.ConfigChecksumAnnotation]
			if got != tt.wantChecksum || present != (tt.wantChecksum != "") {
				t.Errorf("the template has the checksum %q (present: %v), want %q", got, present, tt.wantChecksum)
			}
		})
	}
}

func TestNoProgressMessageSaysWhyAForcedConfigurationWaits(t *testing.T) {
	config := stuckUpgrade(redisv1.SubstatusUpgradeScalingUp)

	message := noProgressMessage(config, progressT0, nil,
		forcedBlock{config: "test-cluster-3", reason: "the upgrade has already started to move shards (SyncingReplicas)"},
		waitReason{})

	want := "; the forced configuration test-cluster-3 cannot replace it because the upgrade has already started to move shards (SyncingReplicas)"
	if !strings.HasSuffix(message, want) {
		t.Errorf("message %q does not end with %q", message, want)
	}
}

func TestReportProgress_TellsWhyAForcedConfigurationWaits(t *testing.T) {
	r, now := progressReconciler(t, 0, stuckUpgrade(redisv1.SubstatusUpgradeScalingUp), progressPod("test-cluster-6", false, "ImagePullBackOff"))
	r.runtimeConfig.SetNoProgressThreshold(60e9)
	r.forcedBlocked = forcedBlock{config: "test-cluster-3", reason: "the upgrade has already started to move shards (SyncingReplicas)"}
	report(t, r, "test-cluster-2")
	*now = progressT0.Add(61e9)

	got := progressingOf(report(t, r, "test-cluster-2"))

	if got == nil || !strings.Contains(got.Message, "the forced configuration test-cluster-3 cannot replace it") {
		t.Errorf("condition %+v does not say why the forced configuration waits", got)
	}
}
