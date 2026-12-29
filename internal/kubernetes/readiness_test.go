// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
)

func readinessConfig(replicas int32, mode string) *redisv1.RedkeyConfig {
	cfg := testConfig()
	cfg.Spec.ReplicasPerPrimary = replicas
	if mode != "" {
		cfg.Spec.Availability = &redisv1.Availability{Readiness: mode}
	}
	return cfg
}

func TestBuildStatefulSet_Readiness(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  *redisv1.RedkeyConfig
		want bool
	}{
		{"clusterAware", readinessConfig(1, redisv1.ReadinessClusterAware), true},
		{"tcp", readinessConfig(1, redisv1.ReadinessTCP), true},
		{"unset", readinessConfig(1, ""), false},
		{"without replicas", readinessConfig(0, redisv1.ReadinessClusterAware), false},
	} {
		pod := buildStatefulSet("test-cluster", "default", tc.cfg, testOwner()).Spec.Template.Spec

		exec := pod.Containers[0].ReadinessProbe.Exec != nil
		mounted := false
		for _, v := range pod.Volumes {
			mounted = mounted || v.ConfigMap != nil && v.ConfigMap.Name == "test-cluster-availability"
		}
		if exec != tc.want || mounted != tc.want {
			t.Errorf("%s: exec probe = %v, availability ConfigMap mounted = %v", tc.name, exec, mounted)
		}
	}
}

func TestReconcileAvailability(t *testing.T) {
	ctx := context.Background()
	c := fake.NewClientBuilder().WithScheme(testScheme).Build()
	owner := testOwner()
	key := types.NamespacedName{Name: AvailabilityConfigMapName(owner.Name), Namespace: owner.Namespace}
	data := func(cfg *redisv1.RedkeyConfig) map[string]string {
		t.Helper()
		if err := ReconcileAvailability(ctx, c, cfg, owner); err != nil {
			t.Fatal(err)
		}
		cm := &corev1.ConfigMap{}
		if err := c.Get(ctx, key, cm); err != nil {
			return nil
		}
		return cm.Data
	}

	if got := data(readinessConfig(1, "")); got != nil {
		t.Fatalf("created without the probe: %v", got)
	}
	steps := []struct {
		name           string
		cfg            *redisv1.RedkeyConfig
		mode, replicas string
	}{
		{"created", readinessConfig(1, redisv1.ReadinessClusterAware), "clusterAware", "1"},
		{"mode changed", readinessConfig(2, redisv1.ReadinessTCP), "tcp", "2"},
		{"replicas changed", readinessConfig(2, redisv1.ReadinessClusterAware), "clusterAware", "2"},
		// The pods can still have the probe: they must not fall back to the strict mode.
		{"turned off", readinessConfig(1, ""), "tcp", "1"},
		{"no replicas", readinessConfig(0, redisv1.ReadinessClusterAware), "tcp", "0"},
	}
	for _, s := range steps {
		got := data(s.cfg)
		if got[availabilityModeKey] != s.mode || got[availabilityReplicasKey] != s.replicas {
			t.Errorf("%s: data = %v", s.name, got)
		}
	}
}
