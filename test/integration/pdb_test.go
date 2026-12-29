// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
)

var _ = Describe("PodDisruptionBudget (integration)", func() {
	It("lets one pod at a time be evicted from a cluster with replicas, also in a PDB that had no size", func() {
		owner := &redisv1.Redkey{
			ObjectMeta: metav1.ObjectMeta{Name: clusterName, Namespace: testNamespace},
			Spec:       redisv1.RedkeySpec{Primaries: 3, ReplicasPerPrimary: 1, Ephemeral: true, Image: "redis:7"},
		}
		Expect(k8sClient.Create(ctx, owner)).To(Succeed())
		DeferCleanup(func() { Expect(k8sClient.Delete(ctx, owner)).To(Succeed()) })

		// The PDB of a Robin that did not set a size.
		existing := &policyv1.PodDisruptionBudget{
			ObjectMeta: metav1.ObjectMeta{Name: clusterName + "-pdb", Namespace: testNamespace},
		}
		Expect(k8sClient.Create(ctx, existing)).To(Succeed())
		DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, existing))).To(Succeed()) })

		config := newConfig("pdb-replicas", 1, 3, 1)
		config.Spec.Pdb.Enabled = true
		Expect(kubernetes.ReconcilePDB(ctx, k8sClient, config, owner)).To(Succeed())

		var pdb policyv1.PodDisruptionBudget
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: clusterName + "-pdb", Namespace: testNamespace}, &pdb)).
			To(Succeed())
		Expect(pdb.Spec.MaxUnavailable).NotTo(BeNil())
		Expect(pdb.Spec.MaxUnavailable.IntValue()).To(Equal(1))
		Expect(pdb.Spec.UnhealthyPodEvictionPolicy).NotTo(BeNil())
		Expect(*pdb.Spec.UnhealthyPodEvictionPolicy).To(Equal(policyv1.IfHealthyBudget))
	})
})
