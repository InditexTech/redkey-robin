// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/layout"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// fakeLayout serves the own view of each ordinal (missing ordinals are unreachable) and records
// the layout actions applied, instead of talking to Redis.
type fakeLayout struct {
	nodes   map[int]layout.Node
	actions []layout.Action
	resets  []int
}

func (f *fakeLayout) install(cr *ClusterReconciler) {
	cr.inspectOrdinal = func(_ context.Context, ordinal int, _ string) (layout.Node, error) {
		n, ok := f.nodes[ordinal]
		if !ok {
			return layout.Node{}, fmt.Errorf("ordinal %d unreachable", ordinal)
		}
		return n, nil
	}
	cr.applyLayoutAction = func(_ context.Context, action layout.Action, _ string) error {
		f.actions = append(f.actions, action)
		return nil
	}
	cr.resetOrdinal = func(_ context.Context, ordinal int, _ string) error {
		f.resets = append(f.resets, ordinal)
		return nil
	}
}

func (f *fakeLayout) applied() []layout.Action {
	out := make([]layout.Action, 0, len(f.actions))
	for _, a := range f.actions {
		out = append(out, layout.Action{Kind: a.Kind, Ordinal: a.Ordinal, TargetID: a.TargetID})
	}
	return out
}

func primaryNode(id, slots string) layout.Node {
	return layout.Node{ID: id, Master: true, Slots: slots}
}
func replicaNode(id, of string) layout.Node { return layout.Node{ID: id, MasterID: of} }

// swappedP3R1 is a 3x1 cluster whose shard 0 was swapped by a failover: ordinal 0 replicates its
// own replica ordinal 3, which serves the slots.
func swappedP3R1() map[int]layout.Node {
	return map[int]layout.Node{
		0: replicaNode("n0", "n3"),
		1: primaryNode("n1", "5461-10922"),
		2: primaryNode("n2", "10923-16383"),
		3: primaryNode("n3", "0-5460"),
		4: replicaNode("n4", "n1"),
		5: replicaNode("n5", "n2"),
	}
}

func replicatedUpgradeConfig(substatus string) *redisv1.RedkeyConfig {
	cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
	cfg.Spec.Primaries = 3
	cfg.Spec.ReplicasPerPrimary = 1
	cfg.Spec.PurgeKeysOnRebalance = boolPtr(false)
	cfg.Status.Substatus.Status = substatus
	return cfg
}

func upgradeStatefulSet(replicas int32) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "default"},
		Spec:       appsv1.StatefulSetSpec{Replicas: &replicas},
		Status:     appsv1.StatefulSetStatus{UpdateRevision: "test-cluster-new"},
	}
}

func newUpgradeReconciler(t *testing.T, objs ...client.Object) (*ClusterReconciler, client.Client) {
	t.Helper()
	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(append([]client.Object{testOwnerCluster()}, objs...)...).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).
		Build()
	return NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig()), fakeClient
}

func statefulSetReplicas(t *testing.T, c client.Client) int32 {
	t.Helper()
	var sts appsv1.StatefulSet
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-cluster", Namespace: "default"}, &sts); err != nil {
		t.Fatalf("getting StatefulSet: %v", err)
	}
	return *sts.Spec.Replicas
}

func expectActions(t *testing.T, f *fakeLayout, want ...layout.Action) {
	t.Helper()
	if want == nil {
		want = []layout.Action{}
	}
	if got := f.applied(); !reflect.DeepEqual(got, want) {
		t.Fatalf("layout actions = %+v, want %+v", got, want)
	}
}

func TestHandleUpgradeStart_RestoresSwappedRolesBeforeScalingUp(t *testing.T) {
	cfg := replicatedUpgradeConfig("")
	cr, c := newUpgradeReconciler(t, cfg, upgradeStatefulSet(6))
	f := &fakeLayout{nodes: swappedP3R1()}
	f.install(cr)

	schedule, err := cr.handleUpgradeStart(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileAfterWaitInterval {
		t.Fatalf("expected reconcileAfterWaitInterval while restoring the layout, got %v", schedule)
	}
	expectActions(t, f, layout.Action{Kind: layout.ActionFailover, Ordinal: 0})
	if got := statefulSetReplicas(t, c); got != 6 {
		t.Fatalf("StatefulSet scaled to %d before the layout was restored", got)
	}
	if cfg.Status.Substatus.Status != "" {
		t.Fatalf("substatus moved to %q before the layout was restored", cfg.Status.Substatus.Status)
	}
}

func TestHandleUpgradeStart_WaitsWhenLayoutCannotBeRestored(t *testing.T) {
	cfg := replicatedUpgradeConfig("")
	cr, c := newUpgradeReconciler(t, cfg, upgradeStatefulSet(6))
	nodes := swappedP3R1()
	delete(nodes, 4)
	f := &fakeLayout{nodes: nodes}
	f.install(cr)

	schedule, err := cr.handleUpgradeStart(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileAfterWaitInterval {
		t.Fatalf("expected reconcileAfterWaitInterval, got %v", schedule)
	}
	expectActions(t, f)
	if got := statefulSetReplicas(t, c); got != 6 {
		t.Fatalf("StatefulSet scaled to %d with an unreachable ordinal", got)
	}
}

func TestHandleUpgradeResharding_RestoresSwappedSourceBeforeCountingSlots(t *testing.T) {
	cfg := replicatedUpgradeConfig(redisv1.SubstatusUpgradeResharding)
	cfg.Status.Substatus.UpgradingPartition = 1
	cr, _ := newUpgradeReconciler(t, cfg, upgradeStatefulSet(8))
	// Shard 1 was swapped mid-upgrade: ordinal 1 replicates its replica ordinal 4.
	nodes := map[int]layout.Node{
		1: replicaNode("n1", "n4"),
		2: primaryNode("n2", ""),
		4: primaryNode("n4", "5461-10922"),
		6: primaryNode("n6", "10923-16383"),
	}
	f := &fakeLayout{nodes: nodes}
	f.install(cr)

	schedule, err := cr.handleUpgradeResharding(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileImmediately {
		t.Fatalf("expected reconcileImmediately after the failover, got %v", schedule)
	}
	expectActions(t, f, layout.Action{Kind: layout.ActionFailover, Ordinal: 1})
}

func TestHandleUpgradeResharding_ReattachesEmptySourceWhoseReplicaServesItsShard(t *testing.T) {
	cfg := replicatedUpgradeConfig(redisv1.SubstatusUpgradeResharding)
	cfg.Status.Substatus.UpgradingPartition = 0
	cr, _ := newUpgradeReconciler(t, cfg, upgradeStatefulSet(8))
	// Ephemeral: pod 0 was recreated mid-upgrade and rejoined as an empty primary after its
	// replica ordinal 3 took over shard 0.
	f := &fakeLayout{nodes: map[int]layout.Node{
		0: primaryNode("n0-new", ""),
		1: primaryNode("n1", "0-10922"),
		3: primaryNode("n3", "10923-16383"),
		6: replicaNode("n6", "n0-old"),
	}}
	f.install(cr)

	schedule, err := cr.handleUpgradeResharding(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileImmediately {
		t.Fatalf("expected reconcileImmediately after attaching the source, got %v", schedule)
	}
	expectActions(t, f, layout.Action{Kind: layout.ActionReplicate, Ordinal: 0, TargetID: "n3"})
}

func TestHandleUpgradeResharding_PromotesDestinationThatReplicatesTheSource(t *testing.T) {
	cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
	cfg.Spec.Primaries = 3
	cfg.Status.Substatus.Status = redisv1.SubstatusUpgradeResharding
	cfg.Status.Substatus.UpgradingPartition = 1
	cr, _ := newUpgradeReconciler(t, cfg, upgradeStatefulSet(4))
	// Partition 1 was drained into ordinal 2, then a failover handed the slots back to ordinal 1
	// and ordinal 2 rejoined as its replica.
	f := &fakeLayout{nodes: map[int]layout.Node{
		1: primaryNode("n1", "5461-10922"),
		2: replicaNode("n2", "n1"),
	}}
	f.install(cr)

	schedule, err := cr.handleUpgradeResharding(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileImmediately {
		t.Fatalf("expected reconcileImmediately after the failover, got %v", schedule)
	}
	expectActions(t, f, layout.Action{Kind: layout.ActionFailover, Ordinal: 2})
}

func TestHandleUpgradeRollingUpdate_DoesNotRecycleDrainedPrimaryServingSlots(t *testing.T) {
	cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
	cfg.Spec.Primaries = 3
	cfg.Status.Substatus.Status = redisv1.SubstatusUpgradeRollingUpdate
	cfg.Status.Substatus.UpgradingPartition = 2
	cr, c := newUpgradeReconciler(t, cfg, upgradeStatefulSet(4), upgradePartitionPod(2, "redis:7", "test-cluster-old"))
	// A failover since the reshard handed slots back to the drained primary.
	(&fakeLayout{nodes: map[int]layout.Node{2: primaryNode("n2", "10923-16383")}}).install(cr)

	schedule, err := cr.handleUpgradeRollingUpdate(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileImmediately {
		t.Fatalf("expected reconcileImmediately, got %v", schedule)
	}
	if cfg.Status.Substatus.Status != redisv1.SubstatusUpgradeResharding {
		t.Fatalf("substatus = %q, want %q", cfg.Status.Substatus.Status, redisv1.SubstatusUpgradeResharding)
	}
	var pod corev1.Pod
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-cluster-2", Namespace: "default"}, &pod); err != nil {
		t.Fatalf("the pod serving slots must not be deleted: %v", err)
	}
}

func TestHandleUpgradeEnding_RestoresSwappedExtraBeforeForgettingIt(t *testing.T) {
	cfg := replicatedUpgradeConfig(redisv1.SubstatusUpgradeEnding)
	cr, _ := newUpgradeReconciler(t, cfg, upgradeStatefulSet(8))
	// The extra primary (ordinal 6) replicates its extra replica, which serves its slots.
	f := &fakeLayout{nodes: map[int]layout.Node{
		6: replicaNode("n6", "n7"),
		7: primaryNode("n7", "10923-16383"),
	}}
	f.install(cr)

	schedule, err := cr.handleUpgradeEnding(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileImmediately {
		t.Fatalf("expected reconcileImmediately after the failover, got %v", schedule)
	}
	expectActions(t, f, layout.Action{Kind: layout.ActionFailover, Ordinal: 6})
}

func TestHandleUpgradeEnding_ReattachesEmptyExtraWhoseReplicaServesItsSlots(t *testing.T) {
	cfg := replicatedUpgradeConfig(redisv1.SubstatusUpgradeEnding)
	cr, _ := newUpgradeReconciler(t, cfg, upgradeStatefulSet(8))
	// Ephemeral: the extra pod was recreated and rejoined empty after its replica took over.
	f := &fakeLayout{nodes: map[int]layout.Node{
		6: primaryNode("n6-new", ""),
		7: primaryNode("n7", "10923-16383"),
	}}
	f.install(cr)

	schedule, err := cr.handleUpgradeEnding(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileImmediately {
		t.Fatalf("expected reconcileImmediately after attaching the extra node, got %v", schedule)
	}
	expectActions(t, f, layout.Action{Kind: layout.ActionReplicate, Ordinal: 6, TargetID: "n7"})
}

func TestHandleUpgradeRollingUpdate_WaitsWhileDrainedPrimaryImportsASlot(t *testing.T) {
	cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
	cfg.Spec.Primaries = 3
	cfg.Status.Substatus.Status = redisv1.SubstatusUpgradeRollingUpdate
	cfg.Status.Substatus.UpgradingPartition = 2
	cr, c := newUpgradeReconciler(t, cfg, upgradeStatefulSet(4), upgradePartitionPod(2, "redis:7", "test-cluster-old"))
	(&fakeLayout{nodes: map[int]layout.Node{2: primaryNode("n2", "[100-<-n1]")}}).install(cr)

	schedule, err := cr.handleUpgradeRollingUpdate(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileAfterWaitInterval {
		t.Fatalf("expected reconcileAfterWaitInterval, got %v", schedule)
	}
	if cfg.Status.Substatus.Status != redisv1.SubstatusUpgradeRollingUpdate {
		t.Fatalf("substatus = %q, want it unchanged", cfg.Status.Substatus.Status)
	}
	var pod corev1.Pod
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-cluster-2", Namespace: "default"}, &pod); err != nil {
		t.Fatalf("a pod importing a slot must not be deleted: %v", err)
	}
}

// A reshard interrupted on the source's last slot leaves a migrating marker on a node without
// slots. Resharding counts it as drained, so recycling must not count it as holding slots, or the
// two phases would bounce forever.
func TestHandleUpgradeRollingUpdate_RecyclesDrainedPrimaryWithStaleMigratingMarker(t *testing.T) {
	cfg := testClusterConfig(redisv1.ClusterStatusUpgrading)
	cfg.Spec.Primaries = 3
	cfg.Status.Substatus.Status = redisv1.SubstatusUpgradeRollingUpdate
	cfg.Status.Substatus.UpgradingPartition = 1
	cr, c := newUpgradeReconciler(t, cfg, upgradeStatefulSet(4), upgradePartitionPod(1, "redis:7", "test-cluster-old"))
	(&fakeLayout{nodes: map[int]layout.Node{1: primaryNode("n1", "[10922->-n2]")}}).install(cr)

	if _, err := cr.handleUpgradeRollingUpdate(context.Background(), cfg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Status.Substatus.Status != redisv1.SubstatusUpgradeRollingUpdate {
		t.Fatalf("substatus = %q, want it unchanged", cfg.Status.Substatus.Status)
	}
	var pod corev1.Pod
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-cluster-1", Namespace: "default"}, &pod); err == nil {
		t.Fatal("the drained pod should have been deleted for recycling")
	}
}

// A primary pod recreated with the new template before its turn (a node drain during the upgrade)
// is not recycled, so after its reshard it is still the replica of the destination that Redis made
// it. It must be reset to an empty primary before its replicas are attached to it.
func TestHandleUpgradeRollingUpdate_ResetsPartitionPodRecreatedBeforeItsTurn(t *testing.T) {
	cfg := replicatedUpgradeConfig(redisv1.SubstatusUpgradeRollingUpdate)
	cfg.Status.Substatus.UpgradingPartition = 0
	replicaPod := upgradePartitionPod(3, "redis:7", "test-cluster-old")
	cr, c := newUpgradeReconciler(t, cfg, upgradeStatefulSet(8),
		upgradePartitionPod(0, "redis:8", "test-cluster-new"), replicaPod)
	f := &fakeLayout{nodes: map[int]layout.Node{0: replicaNode("n0", "n1")}}
	f.install(cr)

	schedule, err := cr.handleUpgradeRollingUpdate(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileImmediately {
		t.Fatalf("expected reconcileImmediately after the reset, got %v", schedule)
	}
	if !reflect.DeepEqual(f.resets, []int{0}) {
		t.Fatalf("resets = %v, want [0]", f.resets)
	}
	var pod corev1.Pod
	if err := c.Get(context.Background(), types.NamespacedName{Name: "test-cluster-3", Namespace: "default"}, &pod); err != nil {
		t.Fatalf("the replica must not be recycled before its primary is an empty primary: %v", err)
	}
}

func TestHandleUpgradeRollingUpdate_ReshardsPartitionPodOnNewTemplateServingSlots(t *testing.T) {
	cfg := replicatedUpgradeConfig(redisv1.SubstatusUpgradeRollingUpdate)
	cfg.Status.Substatus.UpgradingPartition = 0
	cr, _ := newUpgradeReconciler(t, cfg, upgradeStatefulSet(8), upgradePartitionPod(0, "redis:8", "test-cluster-new"))
	f := &fakeLayout{nodes: map[int]layout.Node{0: primaryNode("n0", "0-5460")}}
	f.install(cr)

	schedule, err := cr.handleUpgradeRollingUpdate(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileImmediately || cfg.Status.Substatus.Status != redisv1.SubstatusUpgradeResharding {
		t.Fatalf("got schedule %v and substatus %q, want reconcileImmediately and %q",
			schedule, cfg.Status.Substatus.Status, redisv1.SubstatusUpgradeResharding)
	}
	if len(f.resets) != 0 {
		t.Fatalf("a node serving slots must not be reset, resets = %v", f.resets)
	}
}

func TestHandleUpgradeScalingDown_DoesNotScaleAwayExtraPodServingSlots(t *testing.T) {
	cfg := replicatedUpgradeConfig(redisv1.SubstatusUpgradeScalingDown)
	cr, c := newUpgradeReconciler(t, cfg, upgradeStatefulSet(8))
	(&fakeLayout{nodes: map[int]layout.Node{7: primaryNode("n7", "0-5460")}}).install(cr)

	schedule, err := cr.handleUpgradeScalingDown(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileAfterWaitInterval {
		t.Fatalf("expected reconcileAfterWaitInterval, got %v", schedule)
	}
	if got := statefulSetReplicas(t, c); got != 8 {
		t.Fatalf("StatefulSet scaled down to %d while an extra pod serves slots", got)
	}
}

func TestFlushAndPersistNode_RefusesNodeServingSlots(t *testing.T) {
	// miniredis reports itself as a primary serving every slot.
	mr := miniredis.RunT(t)
	if err := mr.Set("key", "value"); err != nil {
		t.Fatalf("seeding miniredis: %v", err)
	}
	cr := NewClusterReconciler(nil, "test-cluster", "default", config.NewRuntimeConfig())

	err := cr.flushAndPersistNode(context.Background(), mr.Addr(), "")
	if err == nil || !strings.Contains(err.Error(), "serves slots") {
		t.Fatalf("expected a refusal to reset a node serving slots, got %v", err)
	}
	if got, err := mr.Get("key"); err != nil || got != "value" {
		t.Fatalf("the node's data must be kept, got %q (%v)", got, err)
	}
}
