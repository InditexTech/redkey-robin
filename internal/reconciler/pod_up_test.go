// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
)

// markUp gives a pod of the StatefulSet test-cluster what Robin looks at to talk to it: a Redis container that runs and
// an address. It leaves it not Ready, because no flow may depend on that condition (redkey-robin#213).
func markUp(pod *corev1.Pod, ip string) *corev1.Pod {
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "test-cluster"}}
	pod.OwnerReferences = []metav1.OwnerReference{
		*metav1.NewControllerRef(sts, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))}
	pod.Status = corev1.PodStatus{
		Phase:             corev1.PodRunning,
		PodIP:             ip,
		Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
		ContainerStatuses: []corev1.ContainerStatus{{Name: "redis", Started: new(true)}},
	}
	return pod
}

// Every flow that waits for the pods goes on when they are up and none is Ready, which is what a readiness probe that
// depends on the state of the cluster reports while the cluster is formed or a shard is degraded.
func TestFlowsGoOnWithPodsThatAreUpAndNotReady(t *testing.T) {
	for name, tc := range map[string]struct {
		status, substatus string
		pods              int
		run               func(*ClusterReconciler, context.Context, *redisv1.RedkeyConfig) (reconcileSchedule, error)
	}{
		"initialization": {redisv1.ClusterStatusInitializing, "", 3, (*ClusterReconciler).handleInitializing},
		"fast upgrade": {redisv1.ClusterStatusUpgrading, redisv1.SubstatusFastUpgrading, 3,
			(*ClusterReconciler).handleFastUpgradeWaitReady},
		"extra pods of an upgrade": {redisv1.ClusterStatusUpgrading, redisv1.SubstatusUpgradeScalingUp, 4,
			(*ClusterReconciler).handleUpgradeScalingUp},
		"standalone": {redisv1.ClusterStatusInitializing, "", 1, (*ClusterReconciler).handleStandaloneInitializing},
		"scale-up": {redisv1.ClusterStatusScalingUp, "", 3,
			func(cr *ClusterReconciler, ctx context.Context, cfg *redisv1.RedkeyConfig) (reconcileSchedule, error) {
				schedule, done, err := cr.growStatefulSetForScaleUp(ctx, cfg, 3)
				if !done {
					return reconcileImmediately, err
				}
				return schedule, err
			}},
	} {
		for _, up := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, pods up: %v", name, up), func(t *testing.T) {
				cfg := testClusterConfig(tc.status)
				cfg.Spec.Primaries, cfg.Spec.ReplicasPerPrimary = 3, 0
				cfg.Status.Substatus.Status = tc.substatus
				replicas := int32(tc.pods)
				objs := make([]client.Object, 0, 3+tc.pods)
				objs = append(objs, testOwnerCluster(), cfg, &appsv1.StatefulSet{
					ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "default"},
					Spec:       appsv1.StatefulSetSpec{Replicas: &replicas},
					// The count of Ready pods says the opposite of what the pods say.
					Status: appsv1.StatefulSetStatus{ReadyReplicas: map[bool]int32{true: 0, false: replicas}[up]},
				})
				for o := range tc.pods {
					// Nothing listens on the Redis port of the loopback: a flow that goes on fails to connect.
					pod := markUp(upgradePod(o, "rev"), "127.0.0.1")
					pod.Status.ContainerStatuses[0].Started = &up
					objs = append(objs, pod)
				}
				var logs bytes.Buffer
				cr := newStandaloneReconciler(objs...)
				cr.logger = slog.New(slog.NewTextHandler(&logs, nil))
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()

				schedule, err := tc.run(cr, ctx, cfg)

				if waited := strings.Contains(logs.String(), "to be up"); waited == up {
					t.Fatalf("waited for the pods = %v (schedule %v, error %v)\n%s", waited, schedule, err, logs.String())
				}
				if !up && (err != nil || schedule != reconcileAfterWaitInterval) {
					t.Fatalf("got schedule %v and error %v, want a wait", schedule, err)
				}
			})
		}
	}
}
