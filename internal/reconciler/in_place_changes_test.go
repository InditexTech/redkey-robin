// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
)

// inPlaceFixture is an existing cluster (its objects built from the last applied configuration) and the
// configuration that follows it, which starts as the last applied one and is what each case changes.
type inPlaceFixture struct {
	t        *testing.T
	client   client.Client
	cr       *ClusterReconciler
	previous *redisv1.RedkeyConfig
	target   *redisv1.RedkeyConfig
}

func newInPlaceFixture(t *testing.T, standalone bool, mutatePrevious func(*redisv1.RedkeyConfigSpec)) *inPlaceFixture {
	t.Helper()
	owner, previous := testOwnerCluster(), makeConfigWithLabels("test-cluster-1", 1, redisv1.ConfigPhaseApplied, 3, 0)
	if standalone {
		owner, previous = testStandaloneOwner(), testStandaloneConfig(redisv1.ClusterStatusReady, 1)
		previous.Name, previous.Labels = "test-cluster-1", map[string]string{ClusterLabel: "test-cluster"}
		previous.Status.ConfigPhase = redisv1.ConfigPhaseApplied
	}
	previous.Status.Status = redisv1.ClusterStatusReady
	if mutatePrevious != nil {
		mutatePrevious(&previous.Spec)
	}

	target := previous.DeepCopy()
	target.Name, target.ResourceVersion = "test-cluster-2", ""
	target.Spec.Sequence = 2
	target.Status.ConfigPhase = redisv1.ConfigPhaseInProgress

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "test-cluster-0", Namespace: "default", Labels: map[string]string{ClusterLabel: "test-cluster"},
	}}
	c := fake.NewClientBuilder().WithScheme(clusterTestScheme).
		WithObjects(owner, previous.DeepCopy(), pod).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).Build()
	if err := kubernetes.EnsureClusterObjects(context.Background(), c, previous, owner, ""); err != nil {
		t.Fatal(err)
	}
	return &inPlaceFixture{t: t, client: c, previous: previous, target: target,
		cr: NewClusterReconciler(c, "test-cluster", "default", config.NewRuntimeConfig())}
}

// start creates the target configuration and returns it as stored.
func (f *inPlaceFixture) start() *redisv1.RedkeyConfig {
	f.t.Helper()
	if err := f.client.Create(context.Background(), f.target); err != nil {
		f.t.Fatal(err)
	}
	return f.target
}

func (f *inPlaceFixture) config() redisv1.RedkeyConfig {
	f.t.Helper()
	var got redisv1.RedkeyConfig
	if err := f.client.Get(context.Background(), client.ObjectKeyFromObject(f.target), &got); err != nil {
		f.t.Fatal(err)
	}
	return got
}

func (f *inPlaceFixture) service() corev1.Service {
	f.t.Helper()
	var svc corev1.Service
	if err := f.client.Get(context.Background(), types.NamespacedName{Name: "test-cluster", Namespace: "default"}, &svc); err != nil {
		f.t.Fatal(err)
	}
	return svc
}

func (f *inPlaceFixture) statefulSet() appsv1.StatefulSet {
	f.t.Helper()
	var sts appsv1.StatefulSet
	if err := f.client.Get(context.Background(), types.NamespacedName{Name: "test-cluster", Namespace: "default"}, &sts); err != nil {
		f.t.Fatal(err)
	}
	return sts
}

func (f *inPlaceFixture) pdb() (*policyv1.PodDisruptionBudget, bool) {
	f.t.Helper()
	var pdb policyv1.PodDisruptionBudget
	err := f.client.Get(context.Background(), types.NamespacedName{Name: "test-cluster-pdb", Namespace: "default"}, &pdb)
	if apierrors.IsNotFound(err) {
		return nil, false
	}
	if err != nil {
		f.t.Fatal(err)
	}
	return &pdb, true
}

// expectClusterUntouched requires that nothing was done to the cluster: the StatefulSet is the one that was there,
// and so is the pod.
func (f *inPlaceFixture) expectClusterUntouched(sts appsv1.StatefulSet) {
	f.t.Helper()
	if got := f.statefulSet(); got.ResourceVersion != sts.ResourceVersion {
		f.t.Errorf("the StatefulSet was updated (resourceVersion %s -> %s): nothing but the Service and the PDB may change",
			sts.ResourceVersion, got.ResourceVersion)
	}
	var pod corev1.Pod
	if err := f.client.Get(context.Background(), types.NamespacedName{Name: "test-cluster-0", Namespace: "default"}, &pod); err != nil {
		f.t.Errorf("a pod of the cluster was deleted: %v", err)
	}
}

func serviceOverride(labels map[string]string) *redisv1.RedkeyOverrideSpec {
	return &redisv1.RedkeyOverrideSpec{Service: &redisv1.PartialService{Metadata: metav1.ObjectMeta{Labels: labels}}}
}

// redkey-robin#81: a change of the Service override or of the PDB is applied in place. It moved the cluster to
// Upgrading before, with the rolling upgrade (or, in an ephemeral cluster without replicas, the deletion of every
// pod) that it implies, just to update objects that are not part of the pod template.
func TestInPlaceChanges_ServiceOverrideIsAppliedWithoutAnOperation(t *testing.T) {
	for _, standalone := range []bool{false, true} {
		name := "cluster"
		if standalone {
			name = "standalone"
		}
		t.Run(name, func(t *testing.T) {
			f := newInPlaceFixture(t, standalone, nil)
			f.target.Spec.Override = serviceOverride(map[string]string{"platform.inditex.dev/team": "infra"})
			target, before := f.start(), f.statefulSet()

			var err error
			if standalone {
				_, err = f.cr.handleStandaloneConfigChange(context.Background(), target, f.previous)
			} else {
				_, err = f.cr.handleConfigChange(context.Background(), target, f.previous)
			}
			if err != nil {
				t.Fatal(err)
			}

			got := f.config()
			if got.Status.ConfigPhase != redisv1.ConfigPhaseApplied || got.Status.Status != redisv1.ClusterStatusReady {
				t.Errorf("the configuration is %s/%s, want Applied/Ready", got.Status.ConfigPhase, got.Status.Status)
			}
			if label := f.service().Labels["platform.inditex.dev/team"]; label != "infra" {
				t.Errorf("the Service has the label %q, want infra: %v", label, f.service().Labels)
			}
			f.expectClusterUntouched(before)
		})
	}
}

func TestInPlaceChanges_PdbIsAppliedWithoutAnOperation(t *testing.T) {
	f := newInPlaceFixture(t, false, nil)
	f.target.Spec.Pdb = redisv1.Pdb{Enabled: true, PdbSizeUnavailable: intstr.FromInt(1)}
	target, before := f.start(), f.statefulSet()

	if _, err := f.cr.handleConfigChange(context.Background(), target, f.previous); err != nil {
		t.Fatal(err)
	}

	if got := f.config(); got.Status.ConfigPhase != redisv1.ConfigPhaseApplied || got.Status.Status != redisv1.ClusterStatusReady {
		t.Errorf("the configuration is %s/%s, want Applied/Ready", got.Status.ConfigPhase, got.Status.Status)
	}
	pdb, found := f.pdb()
	if !found || pdb.Spec.MaxUnavailable == nil || pdb.Spec.MaxUnavailable.IntValue() != 1 {
		t.Errorf("the PDB was not created with maxUnavailable 1: %+v", pdb)
	}
	f.expectClusterUntouched(before)
}

func TestInPlaceChanges_ADisabledPdbIsDeletedWithoutAnOperation(t *testing.T) {
	f := newInPlaceFixture(t, false, func(s *redisv1.RedkeyConfigSpec) {
		s.Pdb = redisv1.Pdb{Enabled: true, PdbSizeUnavailable: intstr.FromInt(1)}
	})
	if _, found := f.pdb(); !found {
		t.Fatal("the cluster of the case has no PDB")
	}
	f.target.Spec.Pdb = redisv1.Pdb{}
	target, before := f.start(), f.statefulSet()

	if _, err := f.cr.handleConfigChange(context.Background(), target, f.previous); err != nil {
		t.Fatal(err)
	}

	if _, found := f.pdb(); found {
		t.Error("the PDB is still there")
	}
	if got := f.config(); got.Status.ConfigPhase != redisv1.ConfigPhaseApplied {
		t.Errorf("the configuration is %s, want Applied", got.Status.ConfigPhase)
	}
	f.expectClusterUntouched(before)
}

// A change that needs an operation still goes through it, and the operation applies the Service and the PDB.
func TestInPlaceChanges_WithAnImageChangeStillUpgrades(t *testing.T) {
	for _, standalone := range []bool{false, true} {
		name := "cluster"
		if standalone {
			name = "standalone"
		}
		t.Run(name, func(t *testing.T) {
			f := newInPlaceFixture(t, standalone, nil)
			f.target.Spec.Override = serviceOverride(map[string]string{"platform.inditex.dev/team": "infra"})
			f.target.Spec.Image = "redis:8"
			target := f.start()

			var err error
			if standalone {
				_, err = f.cr.handleStandaloneConfigChange(context.Background(), target, f.previous)
			} else {
				_, err = f.cr.handleConfigChange(context.Background(), target, f.previous)
			}
			if err != nil {
				t.Fatal(err)
			}

			got := f.config()
			if got.Status.Status != redisv1.ClusterStatusUpgrading || got.Status.ConfigPhase == redisv1.ConfigPhaseApplied {
				t.Errorf("the configuration is %s/%s, want it Upgrading and not Applied", got.Status.ConfigPhase, got.Status.Status)
			}
		})
	}
}

// A StatefulSet override changes the pod template: it is not an in-place change.
func TestInPlaceChanges_AStatefulSetOverrideStillUpgrades(t *testing.T) {
	f := newInPlaceFixture(t, false, nil)
	f.target.Spec.Override = &redisv1.RedkeyOverrideSpec{
		StatefulSet: &redisv1.PartialStatefulSet{Spec: &redisv1.PartialStatefulSetSpec{MinReadySeconds: int32Ptr(10)}},
	}
	target := f.start()

	if _, err := f.cr.handleConfigChange(context.Background(), target, f.previous); err != nil {
		t.Fatal(err)
	}

	if got := f.config(); got.Status.Status != redisv1.ClusterStatusUpgrading {
		t.Errorf("the status is %s, want Upgrading", got.Status.Status)
	}
}

// If applying the changes failed when the configuration started, it is InProgress while the standalone is Ready, and
// the next cycle applies them: it would stay InProgress for ever otherwise.
func TestInPlaceChanges_AStandaloneThatFailedToApplyThemTriesAgain(t *testing.T) {
	f := newInPlaceFixture(t, true, nil)
	f.target.Spec.Override = serviceOverride(map[string]string{"platform.inditex.dev/team": "infra"})
	target := f.start()

	if _, err := f.cr.ReconcileCluster(context.Background(), target, f.previous); err != nil {
		t.Fatal(err)
	}

	if got := f.config(); got.Status.ConfigPhase != redisv1.ConfigPhaseApplied {
		t.Errorf("the configuration is %s, want Applied", got.Status.ConfigPhase)
	}
	if label := f.service().Labels["platform.inditex.dev/team"]; label != "infra" {
		t.Errorf("the Service has the label %q, want infra", label)
	}
}
