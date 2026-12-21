// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
)

// redkey-robin#160: the lookahead of the scale to zero marks the config that was starting as Superseded and then starts the
// scale-to-zero config. When that second write fails with a conflict, the next cycle has nothing to supersede and no
// previous Applied config, and the scale-to-zero was applied as the creation of a cluster with no primaries: the objects of
// the superseded config were never deleted.
func TestReconcile_AConflictStartingTheScaleToZeroStillDeletesTheClusterObjects(t *testing.T) {
	stuck := makeConfigWithLabels("cfg-stuck", 1, redisv1.ConfigPhaseInProgress, 3, 0)
	stuck.Status.Status = redisv1.ClusterStatusInitializing
	zero := makeConfigWithLabels("cfg-zero", 2, redisv1.ConfigPhasePending, 0, 0)
	owner := testRedkey()
	owner.Spec.Primaries = 0
	objects := []client.Object{
		owner, stuck, zero,
		makeStatefulSet(3),
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "default"}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "default"}},
	}

	// A real conflict is not a single failed call: the copy of the config that the cycle holds is stale, so every write of
	// it in that cycle fails (the log of the run shows the start of the scale to zero and the Progressing condition).
	var failing, injected atomic.Bool
	failing.Store(true)
	fakeClient := fake.NewClientBuilder().WithScheme(testScheme).WithObjects(objects...).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if cfg, ok := obj.(*redisv1.RedkeyConfig); ok && cfg.Name == "cfg-zero" && failing.Load() {
					injected.Store(true)
					return apierrors.NewConflict(schema.GroupResource{Group: "redkey.inditex.dev", Resource: "redkeyconfigs"},
						cfg.Name, nil)
				}
				return c.SubResource(sub).Update(ctx, obj, opts...)
			},
		}).Build()
	r := NewReconciler(fakeClient, "test-cluster", "default",
		config.NewRuntimeConfigWithReconcilerIntervals(5*time.Second, 2*time.Second, 10*time.Second))
	ctx := context.Background()

	if _, onError := r.reconcile(ctx); !onError {
		t.Fatal("the cycle in which the scale to zero could not start must fail, to be retried")
	}
	failing.Store(false)
	if !injected.Load() {
		t.Fatal("the conflict was never injected: the write that starts the scale to zero did not happen")
	}

	for range 5 {
		r.reconcile(ctx)
	}

	var fetched redisv1.RedkeyConfig
	if err := fakeClient.Get(ctx, client.ObjectKeyFromObject(zero), &fetched); err != nil {
		t.Fatal(err)
	}
	if fetched.Status.ConfigPhase != redisv1.ConfigPhaseApplied || fetched.Status.Status != redisv1.ClusterStatusReady {
		t.Fatalf("the scale to zero is %s/%s, want Applied/Ready", fetched.Status.ConfigPhase, fetched.Status.Status)
	}
	if err := fakeClient.Get(ctx, client.ObjectKeyFromObject(stuck), &fetched); err != nil {
		t.Fatal(err)
	}
	if fetched.Status.ConfigPhase != redisv1.ConfigPhaseSuperseded {
		t.Fatalf("the config that was stuck is %s, want Superseded", fetched.Status.ConfigPhase)
	}
	if exists, err := kubernetes.ClusterObjectsExist(ctx, fakeClient, "test-cluster", "default"); err != nil || exists {
		t.Fatalf("the cluster objects of the superseded config still exist (error %v)", err)
	}
	if err := fakeClient.Get(ctx, client.ObjectKeyFromObject(makeStatefulSet(3)), &appsv1.StatefulSet{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the StatefulSet was not deleted: %v", err)
	}
}
