// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
)

func failoverConfig(replicas int32, failover bool) *redisv1.RedkeyConfig {
	cfg := testConfig()
	cfg.Spec.ReplicasPerPrimary = replicas
	cfg.Spec.Availability = &redisv1.Availability{FailoverOnShutdown: failover}
	return cfg
}

func TestBuildStatefulSet_FailoverOnShutdown(t *testing.T) {
	standalone := failoverConfig(1, true)
	standalone.Spec.Mode = redisv1.ModeStandalone
	cases := []struct {
		name string
		cfg  *redisv1.RedkeyConfig
		want bool
	}{
		{"on, with replicas", failoverConfig(1, true), true},
		{"off", failoverConfig(1, false), false},
		{"on, without replicas", failoverConfig(0, true), false},
		{"on, standalone", standalone, false},
		{"unset", testConfig(), false},
	}
	for _, tc := range cases {
		pod := buildStatefulSet("test-cluster", "default", tc.cfg, testOwner()).Spec.Template.Spec

		hook := pod.Containers[0].Lifecycle
		if got := hook != nil && hook.PreStop != nil; got != tc.want {
			t.Errorf("%s: preStop = %v", tc.name, hook)
		}
		grace := pod.TerminationGracePeriodSeconds
		if got := grace != nil && *grace == failoverGracePeriodSeconds; got != tc.want {
			t.Errorf("%s: terminationGracePeriodSeconds = %v", tc.name, grace)
		}
	}
}

func TestBuildStatefulSet_FailoverOnShutdownOverride(t *testing.T) {
	grace := int64(120)
	override := &redisv1.PartialStatefulSet{
		Spec: &redisv1.PartialStatefulSetSpec{
			Template: &redisv1.PartialPodTemplateSpec{
				Spec: redisv1.PartialPodSpec{
					TerminationGracePeriodSeconds: &grace,
					Containers: []corev1.Container{{
						Name: redisContainerName,
						Lifecycle: &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{
							Sleep: &corev1.SleepAction{Seconds: 5},
						}},
					}},
				},
			},
		},
	}
	base := buildStatefulSet("test-cluster", "default", failoverConfig(1, true), testOwner())

	result, err := applyStatefulSetOverride(base, override, "test-cluster", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	pod := result.Spec.Template.Spec
	if *pod.TerminationGracePeriodSeconds != grace {
		t.Errorf("terminationGracePeriodSeconds = %d, want the override's", *pod.TerminationGracePeriodSeconds)
	}
	if hook := pod.Containers[0].Lifecycle.PreStop; hook.Exec != nil || hook.Sleep == nil {
		t.Errorf("preStop = %+v, want the override's handler only", hook)
	}
}
