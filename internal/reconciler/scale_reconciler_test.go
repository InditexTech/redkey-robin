// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/alicebob/miniredis/v2/server"
	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
	"github.com/inditextech/redkey-robin/internal/redis"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func scalingTestConfig(status string, primaries, replicasPerPrimary int32) *redisv1.RedkeyConfig {
	cfg := testClusterConfig(status)
	cfg.Spec.Primaries = primaries
	cfg.Spec.ReplicasPerPrimary = replicasPerPrimary
	return cfg
}

// makeStatefulSet returns a StatefulSet of the given size with no ready pods.
func makeStatefulSet(replicas int32) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "default"},
		Spec:       appsv1.StatefulSetSpec{Replicas: &replicas},
	}
}

// --- Pure helpers ---

func TestFastScalingEligible(t *testing.T) {
	cases := []struct {
		name      string
		ephemeral bool
		replicas  int32
		purge     *bool
		want      bool
	}{
		{"ephemeral no-replicas purge", true, 0, boolPtr(true), true},
		{"not ephemeral", false, 0, boolPtr(true), false},
		{"has replicas", true, 1, boolPtr(true), false},
		{"purge nil", true, 0, nil, false},
		{"purge false", true, 0, boolPtr(false), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := scalingTestConfig("", 3, tc.replicas)
			cfg.Spec.Ephemeral = tc.ephemeral
			cfg.Spec.PurgeKeysOnRebalance = tc.purge
			if got := fastScalingEligible(cfg); got != tc.want {
				t.Fatalf("fastScalingEligible = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestTotalNodes(t *testing.T) {
	cases := []struct {
		primaries, replicas, want int32
	}{
		{3, 0, 3},
		{3, 1, 6},
		{5, 2, 15},
	}
	for _, tc := range cases {
		cfg := scalingTestConfig("", tc.primaries, tc.replicas)
		if got := totalNodes(cfg); got != int(tc.want) {
			t.Fatalf("totalNodes(%d,%d) = %d, want %d", tc.primaries, tc.replicas, got, tc.want)
		}
	}
}

func TestOrdinalOf(t *testing.T) {
	cr := NewClusterReconciler(nil, "test-cluster", "default", config.NewRuntimeConfig())
	cases := []struct {
		name string
		want int
	}{
		{"test-cluster-0", 0},
		{"test-cluster-3", 3},
		{"test-cluster-12", 12},
		{"noordinal", 1 << 30},
		{"trailing-", 1 << 30},
	}
	for _, tc := range cases {
		if got := cr.ordinalOf(tc.name); got != tc.want {
			t.Fatalf("ordinalOf(%q) = %d, want %d", tc.name, got, tc.want)
		}
	}
}

// --- handleScalingUp ---

func TestHandleScalingUp_ScalesStatefulSetAndWaitsForPods(t *testing.T) {
	cfg := scalingTestConfig(redisv1.ClusterStatusScalingUp, 5, 0)
	owner := testOwnerCluster()
	sts := makeStatefulSet(3) // old size, no pods ready

	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(owner, cfg, sts).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).
		Build()

	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())

	schedule, err := cr.handleScalingUp(context.Background(), cfg, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileAfterWaitInterval {
		t.Fatalf("expected wait interval while pods not ready, got %v", schedule)
	}

	replicas, err := kubernetes.GetStatefulSetReplicas(context.Background(), fakeClient, "test-cluster", "default")
	if err != nil {
		t.Fatalf("unexpected error reading replicas: %v", err)
	}
	if replicas != 5 {
		t.Fatalf("expected StatefulSet scaled to 5, got %d", replicas)
	}
}

func TestHandleScalingUp_RoutedViaReconcile(t *testing.T) {
	cfg := scalingTestConfig(redisv1.ClusterStatusScalingUp, 5, 0)
	owner := testOwnerCluster()
	sts := makeStatefulSet(3)

	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(owner, cfg, sts).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).
		Build()

	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())

	if _, err := cr.ReconcileCluster(context.Background(), cfg, nil); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	replicas, err := kubernetes.GetStatefulSetReplicas(context.Background(), fakeClient, "test-cluster", "default")
	if err != nil {
		t.Fatalf("unexpected error reading replicas: %v", err)
	}
	if replicas != 5 {
		t.Fatalf("expected ScalingUp status to scale StatefulSet to 5, got %d", replicas)
	}
}

// --- handleScalingDown ---

// With no pod answering nothing says that the pods the shrink removes own no slots, so the StatefulSet is left alone:
// shrinking it would delete them for good (#144).
func TestHandleScalingDown_DoesNotShrinkWithoutTheKeptNodes(t *testing.T) {
	cfg := scalingTestConfig(redisv1.ClusterStatusScalingDown, 3, 0)
	owner := testOwnerCluster()
	sts := makeStatefulSet(5) // larger than target, no pods

	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(owner, cfg, sts).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).
		Build()

	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())

	schedule, err := cr.handleScalingDown(context.Background(), cfg, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileAfterWaitInterval {
		t.Fatalf("expected wait interval, got %v", schedule)
	}

	replicas, err := kubernetes.GetStatefulSetReplicas(context.Background(), fakeClient, "test-cluster", "default")
	if err != nil {
		t.Fatalf("unexpected error reading replicas: %v", err)
	}
	if replicas != 5 {
		t.Fatalf("expected the StatefulSet to keep its 5 replicas, got %d", replicas)
	}
}

// --- handleFastScaling ---

func TestHandleFastScaling_DeletesStatefulSetAtWrongSize(t *testing.T) {
	cfg := scalingTestConfig(redisv1.ClusterStatusScalingUp, 5, 0)
	cfg.Spec.Ephemeral = true
	cfg.Spec.PurgeKeysOnRebalance = boolPtr(true)
	owner := testOwnerCluster()
	sts := makeStatefulSet(3)

	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(owner, cfg, sts).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).
		Build()

	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())

	schedule, err := cr.handleFastScaling(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileAfterWaitInterval {
		t.Fatalf("expected wait interval, got %v", schedule)
	}

	exists, err := kubernetes.StatefulSetExists(context.Background(), fakeClient, "test-cluster", "default")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if exists {
		t.Fatal("expected StatefulSet to be deleted for fast scaling recreate")
	}
}

func TestHandleFastScaling_RecreatesObjectsWhenMissing(t *testing.T) {
	cfg := scalingTestConfig(redisv1.ClusterStatusScalingUp, 5, 0)
	cfg.Spec.Ephemeral = true
	cfg.Spec.PurgeKeysOnRebalance = boolPtr(true)
	owner := testOwnerCluster()

	fakeClient := fake.NewClientBuilder().
		WithScheme(clusterTestScheme).
		WithObjects(owner, cfg).
		WithStatusSubresource(&redisv1.RedkeyConfig{}).
		Build()

	cr := NewClusterReconciler(fakeClient, "test-cluster", "default", config.NewRuntimeConfig())

	schedule, err := cr.handleFastScaling(context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if schedule != reconcileAfterWaitInterval {
		t.Fatalf("expected wait interval, got %v", schedule)
	}

	exists, err := kubernetes.StatefulSetExists(context.Background(), fakeClient, "test-cluster", "default")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !exists {
		t.Fatal("expected StatefulSet to be recreated for fast scaling")
	}

	replicas, err := kubernetes.GetStatefulSetReplicas(context.Background(), fakeClient, "test-cluster", "default")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if replicas != 5 {
		t.Fatalf("expected recreated StatefulSet sized to 5, got %d", replicas)
	}
}

// --- keptNodesAfterScaleDown ---

// A kept pod that is down is not in nodes, which holds only the pods that answered: the scale-down cannot be
// completed without it, and slicing the nodes used to panic (#125). The kept nodes are those on the surviving
// ordinals, not the first ones that answered: with a kept pod down and a removed one still answering, the removed
// one was taken for a kept one (#144).
func TestKeptNodesAfterScaleDown(t *testing.T) {
	cr := NewClusterReconciler(nil, "test-cluster", "default", config.NewRuntimeConfig())
	nodes := func(ordinals ...int) []*redis.Node {
		out := make([]*redis.Node, 0, len(ordinals))
		for _, i := range ordinals {
			out = append(out, redis.NewNode(fmt.Sprintf("test-cluster-%d", i), fmt.Sprintf("10.0.0.%d:6379", i), ""))
		}
		return out
	}
	names := func(ns []*redis.Node) []string {
		out := make([]string, 0, len(ns))
		for _, n := range ns {
			out = append(out, n.Name)
		}
		return out
	}

	cases := []struct {
		name     string
		ordinals []int
		wantOK   bool
		want     []string
	}{
		{"no node answered", nil, false, nil},
		{"a kept node is down", []int{0, 1}, false, nil},
		{"a kept node is down and a removed one answers", []int{0, 2, 3}, false, nil},
		{"every kept node answers", []int{0, 1, 2}, true, []string{"test-cluster-0", "test-cluster-1", "test-cluster-2"}},
		{"a removed node still answers", []int{0, 1, 2, 3}, true,
			[]string{"test-cluster-0", "test-cluster-1", "test-cluster-2"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kept, ok := keptNodesAfterScaleDown(nodes(tc.ordinals...), 3, cr.ordinalOf)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v (kept %v)", ok, tc.wantOK, names(kept))
			}
			if !slices.Equal(names(kept), tc.want) {
				t.Fatalf("kept = %v, want %v", names(kept), tc.want)
			}
		})
	}
}

// --- hasReplicaNodes ---

func TestHasReplicaNodes(t *testing.T) {
	cases := []struct {
		name  string
		flags []string
		want  bool
	}{
		{"no nodes", nil, false},
		{"only masters", []string{"master", "master"}, false},
		{"one replica", []string{"master", "slave"}, true},
		{"all replicas", []string{"slave", "slave"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var nodes []*redis.Node
			for i, f := range tc.flags {
				n := redis.NewNode(fmt.Sprintf("node-%d", i), fmt.Sprintf("10.0.0.%d:6379", i), "")
				n.Flags = f
				nodes = append(nodes, n)
			}
			if got := hasReplicaNodes(nodes); got != tc.want {
				t.Fatalf("hasReplicaNodes = %v, want %v", got, tc.want)
			}
		})
	}
}

// --- Scale down does NOT use fast scaling when current cluster has replicas ---
// This behavior is tested via hasReplicaNodes (unit) and the integration test
// "does not use fast scaling when transitioning from replicas>0 to replicas=0".
// A full handler-level unit test is not feasible without mocking Redis connections.

// fakeNode is a node whose Redis answers what removeNodes asks: its own CLUSTER NODES entry, CLUSTER FORGET (with
// forgetReply, an error, or OK when empty), CONFIG, INFO, DBSIZE and SHUTDOWN.
type fakeNode struct {
	flags, slots, forgetReply string

	mu                 sync.Mutex
	noFailover         string
	forgotten          []string
	shutdown, unheeded bool
}

func (f *fakeNode) node(t *testing.T, name, id string) *redis.Node {
	t.Helper()
	srv, err := server.NewServer("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	f.noFailover = "no"
	register := func(cmd string, handle func(c *server.Peer, args []string)) {
		if err := srv.Register(cmd, func(c *server.Peer, _ string, args []string) {
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.unheeded {
				c.WriteError("ERR the node does not answer")
				return
			}
			handle(c, args)
		}); err != nil {
			t.Fatal(err)
		}
	}
	register("CLUSTER", func(c *server.Peer, args []string) {
		switch {
		case strings.EqualFold(args[0], "NODES"):
			c.WriteBulk(fmt.Sprintf("%s %s@16379 myself,%s - 0 0 1 connected %s\n",
				id, srv.Addr(), f.flags, f.slots))
		case f.forgetReply != "":
			c.WriteError(f.forgetReply)
		default:
			f.forgotten = append(f.forgotten, args[1])
			c.WriteOK()
		}
	})
	register("CONFIG", func(c *server.Peer, args []string) {
		if strings.EqualFold(args[0], "SET") {
			f.noFailover = args[2]
			c.WriteOK()
			return
		}
		c.WriteStrings([]string{redis.NoFailoverParam, f.noFailover})
	})
	register("INFO", func(c *server.Peer, _ []string) {
		c.WriteBulk("role:" + f.flags + "\r\nmaster_link_status:up\r\n")
	})
	register("DBSIZE", func(c *server.Peer, _ []string) { c.WriteInt(0) })
	register("SHUTDOWN", func(c *server.Peer, _ []string) {
		f.shutdown = true
		c.WriteOK()
	})
	n := redis.NewNode(name, srv.Addr().String(), "")
	n.ID, n.Flags = id, f.flags
	t.Cleanup(func() { _ = n.Close() })
	return n
}

func removalReconciler(logs *bytes.Buffer) *ClusterReconciler {
	cr := NewClusterReconciler(fake.NewClientBuilder().WithScheme(clusterTestScheme).Build(),
		"test-cluster", "default", config.NewRuntimeConfig())
	cr.logger = slog.New(slog.NewTextHandler(logs, nil))
	cr.runtimeConfig.SetFromRobinConfig(&redisv1.RobinConfig{
		Cluster: &redisv1.RobinConfigCluster{ClusterMeetWaitSeconds: intPtr(0)},
	})
	return cr
}

// redkey-robin#198: the replica of a node that a scale-down removes refuses to forget it, since it is its master, and
// setReplicas re-points it to a kept primary right after. That is not a failure to log as a warning, as the refusal of
// any other kind is.
func TestRemoveNodes_DoesNotWarnWhenAReplicaOfTheNodeRefusesToForgetIt(t *testing.T) {
	cases := []struct {
		name, reply string
		wantWarn    bool
	}{
		{"a replica of the node", "ERR Can't forget my master!", false},
		{"a node that already forgot it", "ERR Unknown node 4f3c", false},
		{"any other error", "ERR some other failure", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			cr := removalReconciler(&logs)
			keep := []*redis.Node{
				(&fakeNode{flags: "master"}).node(t, "c-0", "id-0"),
				(&fakeNode{flags: "master", forgetReply: tc.reply}).node(t, "c-3", "id-3"),
			}
			removed := (&fakeNode{flags: "master"}).node(t, "c-7", "id-7")

			if err := cr.removeNodes(context.Background(), keep, []*redis.Node{removed}); err != nil {
				t.Fatal(err)
			}

			if warned := strings.Contains(logs.String(), "Failed to forget node"); warned != tc.wantWarn {
				t.Errorf("warned = %v, want %v:\n%s", warned, tc.wantWarn, logs.String())
			}
			if !strings.Contains(logs.String(), "Removed node from cluster") {
				t.Errorf("the node was not removed:\n%s", logs.String())
			}
		})
	}
}

// redkey-robin#246: what the plan saw as a node to remove may not be so any more when it is removed.
func TestRemoveNodes_StopsAtANodeThatCannotBeRemoved(t *testing.T) {
	cases := []struct {
		name              string
		kept, toBeRemoved *fakeNode
	}{
		{
			"a replica that won an election and owns slots",
			&fakeNode{flags: "master"},
			&fakeNode{flags: "master", slots: "0-5460"},
		},
		{
			"a kept node does not answer",
			&fakeNode{flags: "master", unheeded: true},
			&fakeNode{flags: "slave"},
		},
		{
			"a kept node that is failing owns slots",
			&fakeNode{flags: "master,fail", slots: "0-5460"},
			&fakeNode{flags: "slave"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			cr := removalReconciler(&logs)
			keep := []*redis.Node{tc.kept.node(t, "c-0", "id-0")}
			removed := tc.toBeRemoved.node(t, "c-7", "id-7")
			removed.Flags = "slave"

			if err := cr.removeNodes(context.Background(), keep, []*redis.Node{removed}); err == nil {
				t.Fatalf("the node was removed:\n%s", logs.String())
			}

			if tc.toBeRemoved.shutdown || len(tc.kept.forgotten) > 0 {
				t.Errorf("shutdown = %v, forgotten = %v, want neither", tc.toBeRemoved.shutdown, tc.kept.forgotten)
			}
			if tc.toBeRemoved.noFailover != "no" {
				t.Errorf("the automatic failover of the node was left off")
			}
		})
	}
}

func TestRemoveNodes_TurnsTheAutomaticFailoverOffBeforeRemovingAnyNode(t *testing.T) {
	var logs bytes.Buffer
	cr := removalReconciler(&logs)
	kept := &fakeNode{flags: "master"}
	first, second := &fakeNode{flags: "slave"}, &fakeNode{flags: "slave", unheeded: true}
	remove := []*redis.Node{first.node(t, "c-6", "id-6"), second.node(t, "c-7", "id-7")}

	err := cr.removeNodes(context.Background(), []*redis.Node{kept.node(t, "c-0", "id-0")}, remove)

	if err == nil || !strings.Contains(err.Error(), "c-7") {
		t.Fatalf("err = %v, want one about c-7", err)
	}
	if first.shutdown || len(kept.forgotten) > 0 {
		t.Errorf("a node was removed while another could still win an election: %s", logs.String())
	}
}
