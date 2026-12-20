// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
)

// deadAddr is an address that nothing listens on, in the machine of the test and in any other: port 1 is never used
// by a service of the tests, and 6379 would be the Redis of a developer.
const deadAddr = "127.0.0.1:1"

// initNodeReconciler returns a reconciler whose connection retries are ten attempts backoff seconds apart (a
// production Robin has ten seconds, which is what makes the stall of redkey-robin#138 a minute and a half), and a pod
// of the cluster.
func initNodeReconciler(t *testing.T, pod *corev1.Pod, backoff int) *ClusterReconciler {
	t.Helper()
	runtimeConfig := config.NewRuntimeConfig()
	retries := 10
	runtimeConfig.SetFromRobinConfig(&redisv1.RobinConfig{Cluster: &redisv1.RobinConfigCluster{
		ConnectionMaxRetries: &retries, ConnectionBackOffSeconds: &backoff,
	}})
	builder := fake.NewClientBuilder().WithScheme(clusterTestScheme)
	if pod != nil {
		builder = builder.WithObjects(pod)
	}
	return NewClusterReconciler(builder.Build(), "test-cluster", "default", runtimeConfig)
}

func clusterPod(mutate func(*corev1.Pod)) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-cluster-6", Namespace: "default",
			Labels:      map[string]string{ClusterLabel: "test-cluster", "redkey.inditex.dev/component": "redis"},
			Annotations: map[string]string{kubernetes.RestartGuardAnnotation: "true"},
		},
		Status: corev1.PodStatus{
			PodIP:             "127.0.0.1",
			ContainerStatuses: []corev1.ContainerStatus{{Name: "redis"}},
		},
	}
	mutate(pod)
	return pod
}

// redkey-robin#138: a crash right before a scale-down is not in the status of the pod yet when the cycle lists it, the
// retries of the connection then last a minute and a half, and the pod is recreated only afterwards. The retries have
// to notice that the pod will not answer and stop.
func TestInitNode_StopsRetryingWhenTheRestartOfTheContainerIsReported(t *testing.T) {
	// The first check of the retries still sees the pod as it was listed; the kubelet reports the restart after it.
	gets := 0
	fakeClient := fake.NewClientBuilder().WithScheme(clusterTestScheme).WithObjects(clusterPod(func(*corev1.Pod) {})).
		WithInterceptorFuncs(interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey,
			obj client.Object, opts ...client.GetOption) error {
			err := c.Get(ctx, key, obj, opts...)
			if pod, ok := obj.(*corev1.Pod); ok && err == nil {
				if gets++; gets > 1 {
					pod.Status.ContainerStatuses[0].RestartCount = 1
				}
			}
			return err
		}}).Build()
	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())
	retries, backoff := 10, 1
	cr.runtimeConfig.SetFromRobinConfig(&redisv1.RobinConfig{Cluster: &redisv1.RobinConfigCluster{
		ConnectionMaxRetries: &retries, ConnectionBackOffSeconds: &backoff,
	}})

	start := time.Now()
	node, err := cr.initNode(context.Background(), "test-cluster-6", deadAddr, "")
	elapsed := time.Since(start)

	if err == nil || node != nil {
		t.Fatalf("got %v, %v, want an error and no node", node, err)
	}
	for _, want := range []string{"gave up", "after 2 of 10 attempts", "restart guard keeps Redis stopped", deadAddr} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not say %q", err, want)
		}
	}
	// Without the fix the ten attempts last about fifteen seconds with this backoff.
	if elapsed > 8*time.Second {
		t.Errorf("took %v, want it to stop at the first check after the restart is reported", elapsed)
	}
}

func TestInitNode_StopsAtOnceWhenThePodWillNotAnswer(t *testing.T) {
	now := metav1.Now()
	for name, pod := range map[string]*corev1.Pod{
		"it is being deleted": clusterPod(func(p *corev1.Pod) {
			p.DeletionTimestamp = &now
			p.Finalizers = []string{"test/finalizer"}
		}),
		"it was recreated with another IP": clusterPod(func(p *corev1.Pod) { p.Status.PodIP = "10.9.9.9" }),
		"its container was restarted in place": clusterPod(func(p *corev1.Pod) {
			p.Status.ContainerStatuses[0].RestartCount = 1
		}),
		"it is gone": nil,
	} {
		t.Run(name, func(t *testing.T) {
			cr := initNodeReconciler(t, pod, 10)

			start := time.Now()
			_, err := cr.initNode(context.Background(), "test-cluster-6", deadAddr, "")

			if err == nil || !strings.Contains(err.Error(), "gave up connecting to "+deadAddr+" after 1 of 10 attempts") {
				t.Errorf("error %v, want it to give up after the first attempt", err)
			}
			// It is a failure that the next cycle retries, so it is logged as a WARN (redkey-robin#188).
			var willNotAnswer podWillNotAnswerError
			if !errors.As(err, &willNotAnswer) || cycleErrorLevel(err) != slog.LevelWarn {
				t.Errorf("error %v is not a podWillNotAnswerError logged as a WARN", err)
			}
			if elapsed := time.Since(start); elapsed > 5*time.Second {
				t.Errorf("took %v, want no wait for the 10 s backoff", elapsed)
			}
		})
	}
}

// A persistent pod starts Redis again at the same address, so the retries are what lets the node come back.
func TestInitNode_KeepsRetryingAPodThatMayAnswer(t *testing.T) {
	cr := initNodeReconciler(t, clusterPod(func(p *corev1.Pod) {
		p.Annotations = nil
		p.Status.ContainerStatuses[0].RestartCount = 4
	}), 0)
	retries := 3
	zero := 0
	cr.runtimeConfig.SetFromRobinConfig(&redisv1.RobinConfig{Cluster: &redisv1.RobinConfigCluster{
		ConnectionMaxRetries: &retries, ConnectionBackOffSeconds: &zero,
	}})

	_, err := cr.initNode(context.Background(), "test-cluster-6", deadAddr, "")

	if err == nil || !strings.Contains(err.Error(), "after 3 retries") {
		t.Errorf("error %v, want the failure after every retry", err)
	}
}
