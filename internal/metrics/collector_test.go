// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/redis"
)

func TestCollector_CollectNode(t *testing.T) {
	// Start a miniredis instance.
	mr := miniredis.RunT(t)

	reg := prometheus.NewRegistry()
	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetTopology(3, 1)

	collector := &Collector{
		runtimeConfig:  rtConfig,
		clusterName:    "test-cluster",
		namespace:      "default",
		manager:        NewMetricsManager(reg),
		passwordLoaded: true,
		cachedPassword: "",
	}

	infoKeys := []string{"connected_clients", "used_memory", "total_commands_processed"}

	node := nodeInfo{
		name: "test-cluster-0",
		addr: mr.Addr(),
	}

	err := collector.collectNode(context.Background(), node, "", infoKeys)
	if err != nil {
		t.Fatalf("collectNode failed: %v", err)
	}

	// Gather metrics and verify.
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather: %v", err)
	}

	found := make(map[string]bool)
	for _, f := range families {
		found[f.GetName()] = true
		// Verify labels.
		for _, m := range f.GetMetric() {
			labelMap := make(map[string]string)
			for _, l := range m.GetLabel() {
				labelMap[l.GetName()] = l.GetValue()
			}
			if labelMap["cluster"] != "test-cluster" {
				t.Errorf("expected cluster=test-cluster, got %s", labelMap["cluster"])
			}
			if labelMap["namespace"] != "default" {
				t.Errorf("expected namespace=default, got %s", labelMap["namespace"])
			}
			if labelMap["instanceId"] != "test-cluster-0" {
				t.Errorf("expected instanceId=test-cluster-0, got %s", labelMap["instanceId"])
			}
		}
	}

	// connected_clients should be exposed by miniredis INFO.
	if !found["redkey_connected_clients"] {
		t.Error("expected redkey_connected_clients metric to be registered")
	}
}

func TestCollector_FiltersInfoKeys(t *testing.T) {
	mr := miniredis.RunT(t)

	reg := prometheus.NewRegistry()
	rtConfig := config.NewRuntimeConfig()

	collector := &Collector{
		runtimeConfig:  rtConfig,
		clusterName:    "test-cluster",
		namespace:      "default",
		manager:        NewMetricsManager(reg),
		passwordLoaded: true,
		cachedPassword: "",
	}

	// Only request one key.
	infoKeys := []string{"connected_clients"}
	node := nodeInfo{name: "test-cluster-0", addr: mr.Addr()}

	err := collector.collectNode(context.Background(), node, "", infoKeys)
	if err != nil {
		t.Fatalf("collectNode failed: %v", err)
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather: %v", err)
	}

	for _, f := range families {
		if f.GetName() != "redkey_connected_clients" {
			t.Errorf("unexpected metric %s should have been filtered", f.GetName())
		}
	}
}

func TestCollector_DiscoverNodes(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)

	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetTopology(3, 1)

	// Create fake pods with IPs.
	pods := make([]corev1.Pod, 0, 6)
	for i := range 6 {
		pods = append(pods, corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("my-cluster-%d", i),
				Namespace: "prod",
				Labels: map[string]string{
					"redkey.inditex.dev/cluster":   "my-cluster",
					"redkey.inditex.dev/component": "redis",
				},
			},
			Status: corev1.PodStatus{
				PodIP: fmt.Sprintf("10.0.0.%d", i+1),
			},
		})
	}

	objs := make([]runtime.Object, len(pods))
	for i := range pods {
		objs[i] = &pods[i]
	}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(objs...).Build()

	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "my-cluster",
		namespace:     "prod",
		k8sClient:     fakeClient,
		logger:        slog.Default(),
	}

	nodes := collector.discoverNodes()
	expected := 6 // 3 primaries * 2 (1 primary + 1 replica)
	if len(nodes) != expected {
		t.Fatalf("expected %d nodes, got %d", expected, len(nodes))
	}

	// Verify addresses use pod IPs.
	for _, n := range nodes {
		if !strings.Contains(n.addr, "10.0.0.") {
			t.Errorf("expected pod IP-based address, got %s", n.addr)
		}
		if !strings.HasSuffix(n.addr, ":6379") {
			t.Errorf("expected port 6379, got %s", n.addr)
		}
	}
}

func TestCollector_DiscoverNodes_ZeroPrimaries(t *testing.T) {
	rtConfig := config.NewRuntimeConfig()
	// Default topology is 0 primaries.

	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "my-cluster",
		namespace:     "prod",
		logger:        slog.Default(),
	}

	nodes := collector.discoverNodes()
	if len(nodes) != 0 {
		t.Fatalf("expected 0 nodes with zero primaries, got %d", len(nodes))
	}
}

func TestCollector_StartAndStop(t *testing.T) {
	rtConfig := config.NewRuntimeConfig()
	// Set a very short interval so the loop fires quickly.
	cfg := config.ClusterConfig{}
	_ = cfg

	reg := prometheus.NewRegistry()
	collector := NewCollector(rtConfig, "cluster", "ns", nil, reg)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	err := collector.Start(ctx)
	if err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
}

// Verify the Redis client wrapper works against miniredis.
func TestRedisClient_GetInfo(t *testing.T) {
	mr := miniredis.RunT(t)

	rc := redis.NewClient(mr.Addr(), "")
	defer func() {
		if err := rc.Close(); err != nil {
			t.Logf("close error: %v", err)
		}
	}()

	raw, err := rc.GetInfo(context.Background())
	if err != nil {
		t.Fatalf("GetInfo failed: %v", err)
	}
	if len(raw) == 0 {
		t.Fatal("expected non-empty INFO response")
	}
}

// --- getPassword tests ---

func newFakeScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	return s
}

func TestGetPassword_NoAuth(t *testing.T) {
	// When auth secret is empty, password should be empty string.
	rtConfig := config.NewRuntimeConfig()
	// authSecret is "" by default.

	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "test-cluster",
		namespace:     "default",
		k8sClient:     fake.NewClientBuilder().WithScheme(newFakeScheme()).Build(),
	}

	pw, err := collector.getPassword(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if pw != "" {
		t.Fatalf("expected empty password, got %q", pw)
	}
	// Should be cached now.
	if !collector.passwordLoaded {
		t.Fatal("expected passwordLoaded to be true")
	}
}

func TestGetPassword_SecretExists(t *testing.T) {
	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetAuthSecret("my-redis-secret")

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-redis-secret",
			Namespace: "default",
		},
		Data: map[string][]byte{
			"password": []byte("s3cr3t"),
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(newFakeScheme()).
		WithObjects(secret).
		Build()

	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "test-cluster",
		namespace:     "default",
		k8sClient:     fakeClient,
	}

	pw, err := collector.getPassword(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if pw != "s3cr3t" {
		t.Fatalf("expected 's3cr3t', got %q", pw)
	}

	// Second call should use cache (no k8s call).
	pw2, err := collector.getPassword(context.Background())
	if err != nil {
		t.Fatalf("unexpected error on cached call: %v", err)
	}
	if pw2 != "s3cr3t" {
		t.Fatalf("expected cached 's3cr3t', got %q", pw2)
	}
}

func TestGetPassword_SecretNotFound(t *testing.T) {
	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetAuthSecret("missing-secret")

	fakeClient := fake.NewClientBuilder().
		WithScheme(newFakeScheme()).
		Build()

	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "test-cluster",
		namespace:     "default",
		k8sClient:     fakeClient,
	}

	_, err := collector.getPassword(context.Background())
	if err == nil {
		t.Fatal("expected error for missing secret")
	}
}

func TestGetPassword_SecretMissingPasswordKey(t *testing.T) {
	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetAuthSecret("bad-secret")

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bad-secret",
			Namespace: "default",
		},
		Data: map[string][]byte{
			"wrong-key": []byte("value"),
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(newFakeScheme()).
		WithObjects(secret).
		Build()

	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "test-cluster",
		namespace:     "default",
		k8sClient:     fakeClient,
	}

	_, err := collector.getPassword(context.Background())
	if err == nil {
		t.Fatal("expected error for missing 'password' key")
	}
}

func TestGetPassword_CacheInvalidationOnSecretNameChange(t *testing.T) {
	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetAuthSecret("secret-a")

	secretA := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "secret-a",
			Namespace: "default",
		},
		Data: map[string][]byte{"password": []byte("password-a")},
	}
	secretB := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "secret-b",
			Namespace: "default",
		},
		Data: map[string][]byte{"password": []byte("password-b")},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(newFakeScheme()).
		WithObjects(secretA, secretB).
		Build()

	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "test-cluster",
		namespace:     "default",
		k8sClient:     fakeClient,
	}

	// First call loads from secret-a.
	pw, err := collector.getPassword(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if pw != "password-a" {
		t.Fatalf("expected 'password-a', got %q", pw)
	}

	// Change the secret name in RuntimeConfig (simulates reconciler update).
	rtConfig.SetAuthSecret("secret-b")

	// Should invalidate cache and fetch from secret-b.
	pw, err = collector.getPassword(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if pw != "password-b" {
		t.Fatalf("expected 'password-b' after name change, got %q", pw)
	}
}

func TestGetPassword_TransitionFromAuthToNoAuth(t *testing.T) {
	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetAuthSecret("my-secret")

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-secret",
			Namespace: "default",
		},
		Data: map[string][]byte{"password": []byte("pw123")},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(newFakeScheme()).
		WithObjects(secret).
		Build()

	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "test-cluster",
		namespace:     "default",
		k8sClient:     fakeClient,
	}

	// Load the password.
	pw, err := collector.getPassword(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if pw != "pw123" {
		t.Fatalf("expected 'pw123', got %q", pw)
	}

	// Disable auth.
	rtConfig.SetAuthSecret("")

	pw, err = collector.getPassword(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if pw != "" {
		t.Fatalf("expected empty password after disabling auth, got %q", pw)
	}
}

// --- Collector mid-loop config change tests ---

func TestCollector_CollectReactsToInfoKeysChange(t *testing.T) {
	mr := miniredis.RunT(t)

	reg := prometheus.NewRegistry()
	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetTopology(1, 0)

	// Start with only one key.
	rtConfig.SetFromRobinConfig(&redisv1.RobinConfig{
		Metrics: &redisv1.RobinConfigMetrics{
			RedisInfoKeys: []string{"connected_clients"},
		},
	})

	fakeClient := fake.NewClientBuilder().WithScheme(newFakeScheme()).Build()

	collector := &Collector{
		runtimeConfig:  rtConfig,
		clusterName:    "test-cluster",
		namespace:      "default",
		manager:        NewMetricsManager(reg),
		k8sClient:      fakeClient,
		passwordLoaded: true,
		cachedPassword: "",
	}

	// Override discoverNodes to use miniredis address.
	// We'll call collect directly, but first need to set up the topology.
	// Since discoverNodes uses predictable DNS names, we'll test via collectNode.
	node := nodeInfo{name: "test-cluster-0", addr: mr.Addr()}

	// Collect with one key.
	err := collector.collectNode(context.Background(), node, "", []string{"connected_clients"})
	if err != nil {
		t.Fatalf("first collectNode failed: %v", err)
	}

	families, _ := reg.Gather()
	if len(families) != 1 {
		t.Fatalf("expected 1 metric family after first collect, got %d", len(families))
	}
	// Now change the info keys to include more.
	// Use total_connections_received which miniredis does expose.
	err = collector.collectNode(context.Background(), node, "", []string{"connected_clients", "total_connections_received"})
	if err != nil {
		t.Fatalf("second collectNode failed: %v", err)
	}

	families, _ = reg.Gather()
	foundNew := false
	for _, f := range families {
		if f.GetName() == "redkey_total_connections_received" {
			foundNew = true
		}
	}
	if !foundNew {
		t.Error("expected redkey_total_connections_received metric after info keys change")
	}
}

func TestCollector_CollectStillPublishesHealthWhenNoInfoKeys(t *testing.T) {
	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetTopology(1, 0)
	rtConfig.SetFromRobinConfig(&redisv1.RobinConfig{
		Metrics: &redisv1.RobinConfigMetrics{
			RedisInfoKeys: []string{},
		},
	})

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cluster-0",
			Namespace: "ns",
			Labels: map[string]string{
				"redkey.inditex.dev/cluster":   "cluster",
				"redkey.inditex.dev/component": "redis",
			},
		},
		Status: corev1.PodStatus{PodIP: "10.0.0.1"},
	}
	fakeClient := fake.NewClientBuilder().WithScheme(newFakeScheme()).WithRuntimeObjects(pod).Build()

	reg := prometheus.NewRegistry()
	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "cluster",
		namespace:     "ns",
		k8sClient:     fakeClient,
		manager:       NewMetricsManager(reg),
		healthChecker: &fakeHealthChecker{
			report: &health.Report{
				MembershipOK:                  true,
				SlotsCoveredOK:                true,
				BalancedOK:                    true,
				ClusterCheckOK:                true,
				Healthy:                       true,
				ClusterCheckCommandOutputCode: 0,
			},
		},
		passwordLoaded: true,
		cachedPassword: "",
		logger:         slog.Default(),
	}

	collector.collect(context.Background())

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather metrics: %v", err)
	}

	assertGaugeValue(t, families, "redkey_cluster_healthy", 1)
}

func TestCollector_CollectReactsToTopologyChange(t *testing.T) {
	rtConfig := config.NewRuntimeConfig()

	// Create pods for the maximum topology (6 nodes).
	pods := make([]runtime.Object, 0, 6)
	for i := range 6 {
		pods = append(pods, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("my-cluster-%d", i),
				Namespace: "default",
				Labels: map[string]string{
					"redkey.inditex.dev/cluster":   "my-cluster",
					"redkey.inditex.dev/component": "redis",
				},
			},
			Status: corev1.PodStatus{PodIP: fmt.Sprintf("10.0.0.%d", i+1)},
		})
	}
	fakeClient := fake.NewClientBuilder().WithScheme(newFakeScheme()).WithRuntimeObjects(pods...).Build()

	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "my-cluster",
		namespace:     "default",
		k8sClient:     fakeClient,
		logger:        slog.Default(),
	}

	// Initially 0 primaries — discoverNodes returns early before listing pods.
	nodes := collector.discoverNodes()
	if len(nodes) != 0 {
		t.Fatalf("expected 0 nodes initially, got %d", len(nodes))
	}

	// Change topology — now pods are listed, returns all matching pods.
	rtConfig.SetTopology(3, 1)
	nodes = collector.discoverNodes()
	if len(nodes) != 6 {
		t.Fatalf("expected 6 nodes after topology change, got %d", len(nodes))
	}

	// With fewer pods, still returns all pods that exist with matching labels.
	rtConfig.SetTopology(2, 0)
	nodes = collector.discoverNodes()
	// All 6 pods still have the labels, so we get 6 (pod listing is label-based, not topology-based).
	if len(nodes) != 6 {
		t.Fatalf("expected 6 nodes (all labeled pods), got %d", len(nodes))
	}
}

func TestCollector_CollectSkipsWhenNoInfoKeys(t *testing.T) {
	rtConfig := config.NewRuntimeConfig()
	// Set empty info keys.
	rtConfig.SetFromRobinConfig(&redisv1.RobinConfig{
		Metrics: &redisv1.RobinConfigMetrics{
			RedisInfoKeys: []string{},
		},
	})

	reg := prometheus.NewRegistry()
	fakeClient := fake.NewClientBuilder().WithScheme(newFakeScheme()).Build()

	collector := NewCollector(rtConfig, "cluster", "ns", fakeClient, reg)

	// Should not panic or error — just skip.
	collector.collect(context.Background())

	families, _ := reg.Gather()
	if len(families) != 0 {
		t.Fatalf("expected 0 metrics when no info keys configured, got %d", len(families))
	}
}

func TestCollector_MetricsLabelsAppearOnMetrics(t *testing.T) {
	mr := miniredis.RunT(t)

	reg := prometheus.NewRegistry()
	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetTopology(1, 0)

	// Set metrics labels (metadata).
	rtConfig.SetFromRobinConfig(&redisv1.RobinConfig{
		Metrics: &redisv1.RobinConfigMetrics{
			RedisInfoKeys: []string{"connected_clients"},
			MetricsLabels: map[string]string{
				"tenant":      "global",
				"environment": "production",
			},
		},
	})

	collector := &Collector{
		runtimeConfig:  rtConfig,
		clusterName:    "test-cluster",
		namespace:      "default",
		manager:        NewMetricsManager(reg),
		passwordLoaded: true,
		cachedPassword: "",
	}

	node := nodeInfo{name: "test-cluster-0", addr: mr.Addr()}
	err := collector.collectNode(context.Background(), node, "", []string{"connected_clients"})
	if err != nil {
		t.Fatalf("collectNode failed: %v", err)
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather: %v", err)
	}

	var found bool
	for _, f := range families {
		if f.GetName() == "redkey_connected_clients" {
			found = true
			m := f.GetMetric()[0]
			labelMap := make(map[string]string)
			for _, l := range m.GetLabel() {
				labelMap[l.GetName()] = l.GetValue()
			}
			// Verify base labels.
			if labelMap["cluster"] != "test-cluster" {
				t.Errorf("expected cluster=test-cluster, got %s", labelMap["cluster"])
			}
			if labelMap["namespace"] != "default" {
				t.Errorf("expected namespace=default, got %s", labelMap["namespace"])
			}
			if labelMap["instanceId"] != "test-cluster-0" {
				t.Errorf("expected instanceId=test-cluster-0, got %s", labelMap["instanceId"])
			}
			// Verify metadata labels.
			if labelMap["tenant"] != "global" {
				t.Errorf("expected tenant=global, got %s", labelMap["tenant"])
			}
			if labelMap["environment"] != "production" {
				t.Errorf("expected environment=production, got %s", labelMap["environment"])
			}
		}
	}
	if !found {
		t.Fatal("metric redkey_connected_clients not found")
	}
}

func TestCollector_MetricsLabelKeyChangeResetsRegistry(t *testing.T) {
	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetFromRobinConfig(&redisv1.RobinConfig{
		Metrics: &redisv1.RobinConfigMetrics{
			MetricsLabels: map[string]string{"env": "staging"},
		},
	})

	reg := NewResettableRegistry()
	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "test-cluster",
		namespace:     "default",
		manager:       NewMetricsManager(reg),
		logger:        slog.Default(),
	}

	collector.reconcileMetricsLabelSchema()
	collector.processSingleMetric("connected_clients", "1", collector.buildNodeTags("test-cluster-0"))

	rtConfig.SetFromRobinConfig(&redisv1.RobinConfig{
		Metrics: &redisv1.RobinConfigMetrics{
			MetricsLabels: map[string]string{"region": "eu"},
		},
	})
	collector.reconcileMetricsLabelSchema()
	collector.processSingleMetric("connected_clients", "2", collector.buildNodeTags("test-cluster-0"))

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather: %v", err)
	}

	family := metricFamilyByName(families, "redkey_connected_clients")
	if family == nil {
		t.Fatal("metric redkey_connected_clients not found")
	}
	if len(family.GetMetric()) != 1 {
		t.Fatalf("expected exactly 1 metric after registry reset, got %d", len(family.GetMetric()))
	}

	metric := family.GetMetric()[0]
	labels := metricLabels(metric)
	if _, exists := labels["env"]; exists {
		t.Fatalf("expected env label to be absent after key change, got labels %v", labels)
	}
	if labels["region"] != "eu" {
		t.Fatalf("expected region=eu, got labels %v", labels)
	}
	if value := metric.GetGauge().GetValue(); value != 2 {
		t.Fatalf("expected gauge value 2, got %f", value)
	}
}

func TestCollector_MetricsLabelValueChangeResetsMetricValuesOnly(t *testing.T) {
	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetFromRobinConfig(&redisv1.RobinConfig{
		Metrics: &redisv1.RobinConfigMetrics{
			MetricsLabels: map[string]string{"env": "staging"},
		},
	})

	reg := NewResettableRegistry()
	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "test-cluster",
		namespace:     "default",
		manager:       NewMetricsManager(reg),
		logger:        slog.Default(),
	}

	collector.reconcileMetricsLabelSchema()
	collector.processSingleMetric("connected_clients", "1", collector.buildNodeTags("test-cluster-0"))

	rtConfig.SetFromRobinConfig(&redisv1.RobinConfig{
		Metrics: &redisv1.RobinConfigMetrics{
			MetricsLabels: map[string]string{"env": "prod"},
		},
	})
	collector.reconcileMetricsLabelSchema()
	collector.processSingleMetric("connected_clients", "2", collector.buildNodeTags("test-cluster-0"))

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather: %v", err)
	}

	family := metricFamilyByName(families, "redkey_connected_clients")
	if family == nil {
		t.Fatal("metric redkey_connected_clients not found")
	}
	if len(family.GetMetric()) != 1 {
		t.Fatalf("expected exactly 1 metric after value change reset, got %d", len(family.GetMetric()))
	}

	metric := family.GetMetric()[0]
	labels := metricLabels(metric)
	if labels["env"] != "prod" {
		t.Fatalf("expected env=prod, got labels %v", labels)
	}
	if value := metric.GetGauge().GetValue(); value != 2 {
		t.Fatalf("expected gauge value 2, got %f", value)
	}
}

// The series of a node are not replaced by anything when the node is gone: after a scale-down they would be
// exported with their last value until Robin restarted.
func TestCollector_PruneGoneInstances_RemovesTheSeriesOfRemovedNodes(t *testing.T) {
	mr0 := miniredis.RunT(t)
	mr1 := miniredis.RunT(t)
	reg := prometheus.NewRegistry()
	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetTopology(3, 1)
	collector := &Collector{
		runtimeConfig:  rtConfig,
		clusterName:    "test-cluster",
		namespace:      "default",
		manager:        NewMetricsManager(reg),
		passwordLoaded: true,
		logger:         slog.Default(),
	}
	node0 := nodeInfo{name: "test-cluster-0", addr: mr0.Addr()}
	node1 := nodeInfo{name: "test-cluster-1", addr: mr1.Addr()}
	infoKeys := []string{"connected_clients"}

	collector.pruneGoneInstances([]nodeInfo{node0, node1})
	for _, node := range []nodeInfo{node0, node1} {
		if err := collector.collectNode(context.Background(), node, "", infoKeys); err != nil {
			t.Fatalf("collectNode failed: %v", err)
		}
	}
	if got := instancesOf(t, reg, "redkey_connected_clients"); len(got) != 2 {
		t.Fatalf("instances before the scale-down = %v, want both", got)
	}

	collector.pruneGoneInstances([]nodeInfo{node0})

	// A pod that is being recreated has no IP for a moment and is not discovered: its series stay for one cycle.
	if got := instancesOf(t, reg, "redkey_connected_clients"); len(got) != 2 {
		t.Fatalf("instances after one cycle without test-cluster-1 = %v, want both: it may come back", got)
	}

	collector.pruneGoneInstances([]nodeInfo{node0})

	if got := instancesOf(t, reg, "redkey_connected_clients"); len(got) != 1 || got[0] != "test-cluster-0" {
		t.Errorf("instances after the scale-down = %v, want only test-cluster-0", got)
	}
}

// A node that is missing from one cycle and comes back keeps its series, and the count starts again: it takes two
// more cycles in a row without it to remove them.
func TestCollector_PruneGoneInstances_AReturningNodeKeepsItsSeries(t *testing.T) {
	mr0 := miniredis.RunT(t)
	mr1 := miniredis.RunT(t)
	reg := prometheus.NewRegistry()
	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetTopology(3, 1)
	collector := &Collector{
		runtimeConfig:  rtConfig,
		clusterName:    "test-cluster",
		namespace:      "default",
		manager:        NewMetricsManager(reg),
		passwordLoaded: true,
		logger:         slog.Default(),
	}
	node0 := nodeInfo{name: "test-cluster-0", addr: mr0.Addr()}
	node1 := nodeInfo{name: "test-cluster-1", addr: mr1.Addr()}
	for _, node := range []nodeInfo{node0, node1} {
		if err := collector.collectNode(context.Background(), node, "", []string{"connected_clients"}); err != nil {
			t.Fatalf("collectNode failed: %v", err)
		}
	}

	collector.pruneGoneInstances([]nodeInfo{node0, node1})
	collector.pruneGoneInstances([]nodeInfo{node0}) // missing once
	collector.pruneGoneInstances([]nodeInfo{node0, node1})
	collector.pruneGoneInstances([]nodeInfo{node0}) // missing once again, not twice in a row

	if got := instancesOf(t, reg, "redkey_connected_clients"); len(got) != 2 {
		t.Errorf("instances = %v, want both: the node was never missing for two cycles in a row", got)
	}
}

func TestCollector_StringMetricExposedAsGaugeMinus1(t *testing.T) {
	reg := prometheus.NewRegistry()
	rtConfig := config.NewRuntimeConfig()

	collector := &Collector{
		runtimeConfig:  rtConfig,
		clusterName:    "test-cluster",
		namespace:      "default",
		manager:        NewMetricsManager(reg),
		passwordLoaded: true,
		cachedPassword: "",
	}

	tags := collector.buildNodeTags("test-cluster-0")

	// Directly test processSingleMetric with a string value.
	collector.processSingleMetric("redis_version", "7.2.4", tags)

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather: %v", err)
	}

	var found bool
	for _, f := range families {
		if f.GetName() == "redkey_version" {
			found = true
			m := f.GetMetric()[0]
			if m.GetGauge().GetValue() != -1 {
				t.Fatalf("expected gauge=-1 for string metric, got %f", m.GetGauge().GetValue())
			}
			// The string value should appear as an additional label.
			labelMap := make(map[string]string)
			for _, l := range m.GetLabel() {
				labelMap[l.GetName()] = l.GetValue()
			}
			if labelMap["redis_version"] != "7.2.4" {
				t.Errorf("expected redis_version=7.2.4, got %s", labelMap["redis_version"])
			}
		}
	}
	if !found {
		t.Fatal("metric redkey_version not found")
	}
}

func TestCollector_CompoundValueCreatesSubMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	rtConfig := config.NewRuntimeConfig()

	collector := &Collector{
		runtimeConfig:  rtConfig,
		clusterName:    "test-cluster",
		namespace:      "default",
		manager:        NewMetricsManager(reg),
		passwordLoaded: true,
		cachedPassword: "",
	}

	tags := collector.buildNodeTags("test-cluster-0")

	// Simulate a compound value like cmdstat_get:calls=100,usec=500,usec_per_call=5.0
	collector.processSubmetrics("cmdstat_get", "calls=100,usec=500,usec_per_call=5.00", tags)

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather: %v", err)
	}

	expected := map[string]float64{
		"redkey_cmdstat_get_calls":         100,
		"redkey_cmdstat_get_usec":          500,
		"redkey_cmdstat_get_usec_per_call": 5.0,
	}

	found := make(map[string]float64)
	for _, f := range families {
		for _, m := range f.GetMetric() {
			found[f.GetName()] = m.GetGauge().GetValue()
		}
	}

	for name, val := range expected {
		if found[name] != val {
			t.Errorf("expected %s=%f, got %f", name, val, found[name])
		}
	}
}

func TestCollector_KeyspaceMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	rtConfig := config.NewRuntimeConfig()

	collector := &Collector{
		runtimeConfig:  rtConfig,
		clusterName:    "test-cluster",
		namespace:      "default",
		manager:        NewMetricsManager(reg),
		passwordLoaded: true,
		cachedPassword: "",
	}

	tags := collector.buildNodeTags("test-cluster-0")

	keyspaces := map[string]string{
		"db0": "keys=1500,expires=50,avg_ttl=2000",
	}

	collector.processKeyspaceMetrics(keyspaces, tags)

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather: %v", err)
	}

	expected := map[string]float64{
		"redkey_keyspace_keys":    1500,
		"redkey_keyspace_expires": 50,
		"redkey_keyspace_avg_ttl": 2000,
	}

	found := make(map[string]float64)
	for _, f := range families {
		for _, m := range f.GetMetric() {
			found[f.GetName()] = m.GetGauge().GetValue()
			// Verify database label.
			for _, l := range m.GetLabel() {
				if l.GetName() == "database" && l.GetValue() != "db0" {
					t.Errorf("expected database=db0, got %s", l.GetValue())
				}
			}
		}
	}

	for name, val := range expected {
		if found[name] != val {
			t.Errorf("expected %s=%f, got %f", name, val, found[name])
		}
	}
}

type fakeHealthChecker struct {
	report   *health.Report
	err      error
	nodes    []health.Node
	password string
}

func (f *fakeHealthChecker) Check(_ context.Context, nodes []health.Node, password string, desiredPrimaries, desiredReplicasPerPrimary int) (*health.Report, error) {
	f.nodes = append([]health.Node(nil), nodes...)
	f.password = password
	return f.report, f.err
}

func TestCollector_ProcessClusterNodes_SlotCounts(t *testing.T) {
	tests := []struct {
		name  string
		slots string
		want  float64
	}{
		{name: "empty replica", want: 0},
		{name: "single slot", slots: "42", want: 1},
		{name: "contiguous range", slots: "0-5460", want: 5461},
		{name: "fragmented ranges", slots: "0-99 200-299 400", want: 201},
		{name: "boundaries", slots: "0 16383", want: 2},
		{name: "whitespace", slots: "  0-9\t20  ", want: 11},
		{name: "migration markers", slots: "0-99 [42->-other] [200-<-other]", want: 100},
		{name: "markers without ownership", slots: "[42->-other] [200-<-other]", want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			collector := &Collector{
				runtimeConfig: config.NewRuntimeConfig(),
				clusterName:   "test-cluster",
				namespace:     "default",
				manager:       NewMetricsManager(reg),
				logger:        slog.Default(),
			}
			collector.processClusterNodes([]redis.ClusterNode{{
				ID: "node-1", IP: "10.0.0.1", Flags: "slave",
				Primary: "primary-1", State: "connected", Slots: tt.slots,
			}})

			families, err := reg.Gather()
			if err != nil {
				t.Fatalf("failed to gather metrics: %v", err)
			}
			assertGaugeValue(t, families, "redkey_node_slots_count", tt.want)
		})
	}
}

func TestCollector_ProcessClusterNodes_FragmentedLabelsStayBounded(t *testing.T) {
	reg := prometheus.NewRegistry()
	rtConfig := config.NewRuntimeConfig()
	rtConfig.SetFromRobinConfig(&redisv1.RobinConfig{
		Metrics: &redisv1.RobinConfigMetrics{
			MetricsLabels: map[string]string{"slot": "blue"},
		},
	})
	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "test-cluster",
		namespace:     "default",
		manager:       NewMetricsManager(reg),
		logger:        slog.Default(),
	}

	slotLists := make([][]string, 3)
	for slot := range redis.TotalClusterSlots {
		index := (slot + 1) % len(slotLists)
		slotLists[index] = append(slotLists[index], fmt.Sprint(slot))
	}
	nodes := make([]redis.ClusterNode, len(slotLists))
	expectedCounts := map[string]float64{}
	expectedLabels := map[string]map[string]string{}
	for i, slots := range slotLists {
		node := redis.ClusterNode{
			ID: fmt.Sprintf("%040x", i+1), IP: fmt.Sprintf("10.0.0.%d", i+1),
			Flags: "master", Primary: "-", State: "connected", Slots: strings.Join(slots, " "),
		}
		if len(node.Slots) <= 500 {
			t.Fatalf("fixture must exceed the backend label limit, got %d characters", len(node.Slots))
		}
		nodes[i] = node
		expectedCounts[node.ID] = float64(len(slots))
		expectedLabels[node.ID] = map[string]string{
			"cluster": "test-cluster", "namespace": "default", "slot": "blue",
			"nodeId": node.ID, "nodeIp": node.IP, "role": node.Flags,
			"primaryId": node.Primary, "state": node.State,
		}
	}

	earliestTimestamp := float64(time.Now().Unix())
	collector.processClusterNodes(nodes)
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather metrics: %v", err)
	}
	for _, name := range []string{"redkey_nodes_metrics", "redkey_node_slots_count"} {
		family := metricFamilyByName(families, name)
		if family == nil || len(family.GetMetric()) != len(nodes) {
			t.Fatalf("expected one %s sample per node, got %v", name, family)
		}
		for _, metric := range family.GetMetric() {
			labels := metricLabels(metric)
			if !maps.Equal(labels, expectedLabels[labels["nodeId"]]) {
				t.Errorf("unexpected labels for %s node %s", name, labels["nodeId"])
			}
			for key, value := range labels {
				if len(value) > 500 {
					t.Errorf("%s label %s exceeds 500 characters: %d", name, key, len(value))
				}
			}
			value := metric.GetGauge().GetValue()
			if name == "redkey_node_slots_count" {
				if value != expectedCounts[labels["nodeId"]] {
					t.Errorf("unexpected slot count for %s: %f", labels["nodeId"], value)
				}
			} else if value < earliestTimestamp || value > float64(time.Now().Unix()+1) {
				t.Errorf("metadata value must remain the collection timestamp, got %f", value)
			}
		}
	}
}

func TestCollector_ProcessClusterNodes_UpdatesAndRemovesSamples(t *testing.T) {
	reg := prometheus.NewRegistry()
	collector := &Collector{
		runtimeConfig: config.NewRuntimeConfig(),
		clusterName:   "test-cluster",
		namespace:     "default",
		manager:       NewMetricsManager(reg),
		logger:        slog.Default(),
	}
	nodeB := redis.ClusterNode{
		ID: "node-b", IP: "10.0.0.2", Flags: "master", Primary: "-", State: "connected", Slots: "10-19",
	}
	steps := []struct {
		name     string
		nodeA    redis.ClusterNode
		includeB bool
		countA   float64
	}{
		{
			name:     "initial ownership",
			nodeA:    redis.ClusterNode{ID: "node-a", IP: "10.0.0.1", Flags: "master", Primary: "-", State: "connected", Slots: "0-9"},
			includeB: true, countA: 10,
		},
		{
			name:     "ownership changes without new series",
			nodeA:    redis.ClusterNode{ID: "node-a", IP: "10.0.0.1", Flags: "master", Primary: "-", State: "connected", Slots: "0-4"},
			includeB: true, countA: 5,
		},
		{
			name:     "role primary state and address change",
			nodeA:    redis.ClusterNode{ID: "node-a", IP: "10.0.0.3", Flags: "slave", Primary: "node-b", State: "disconnected"},
			includeB: true, countA: 0,
		},
		{
			name:  "node removed",
			nodeA: redis.ClusterNode{ID: "node-a", IP: "10.0.0.3", Flags: "slave", Primary: "node-b", State: "disconnected"},
		},
	}

	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			nodes := []redis.ClusterNode{step.nodeA}
			expectedCounts := map[string]float64{"node-a": step.countA}
			expectedNodes := map[string]redis.ClusterNode{"node-a": step.nodeA}
			if step.includeB {
				nodes = append(nodes, nodeB)
				expectedCounts[nodeB.ID] = 10
				expectedNodes[nodeB.ID] = nodeB
			}
			collector.processClusterNodes(nodes)
			families, err := reg.Gather()
			if err != nil {
				t.Fatalf("failed to gather metrics: %v", err)
			}
			for _, name := range []string{"redkey_nodes_metrics", "redkey_node_slots_count"} {
				family := metricFamilyByName(families, name)
				if family == nil || len(family.GetMetric()) != len(nodes) {
					t.Fatalf("expected %d current %s samples, got %v", len(nodes), name, family)
				}
				for _, metric := range family.GetMetric() {
					labels := metricLabels(metric)
					node, exists := expectedNodes[labels["nodeId"]]
					if !exists || labels["nodeIp"] != node.IP || labels["role"] != node.Flags ||
						labels["primaryId"] != node.Primary || labels["state"] != node.State {
						t.Errorf("stale or unexpected %s labels: %v", name, labels)
					}
					if _, exists := labels["slots"]; exists {
						t.Errorf("raw slots must not be a label of %s", name)
					}
					if name == "redkey_node_slots_count" && metric.GetGauge().GetValue() != expectedCounts[node.ID] {
						t.Errorf("unexpected slot count for %s: %f", node.ID, metric.GetGauge().GetValue())
					}
				}
			}
		})
	}

	collector.processClusterNodes(nil)
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather metrics: %v", err)
	}
	if len(families) != 0 {
		t.Fatalf("expected all node samples to be removed, got %v", families)
	}
}

func TestCollector_ProcessClusterNodes_InvalidOwnershipRemovesCount(t *testing.T) {
	reg := prometheus.NewRegistry()
	var logs strings.Builder
	collector := &Collector{
		runtimeConfig: config.NewRuntimeConfig(),
		clusterName:   "test-cluster",
		namespace:     "default",
		manager:       NewMetricsManager(reg),
		logger:        slog.New(slog.NewTextHandler(&logs, nil)),
	}
	nodes := []redis.ClusterNode{
		{ID: "node-a", IP: "10.0.0.1", Flags: "master", Primary: "-", State: "connected", Slots: "0-4"},
		{ID: "node-b", IP: "10.0.0.2", Flags: "master", Primary: "-", State: "connected", Slots: "5"},
	}
	collector.processClusterNodes(nodes)
	for _, invalid := range []string{"0-4 invalid", "100-5", "16384"} {
		nodes[0].Slots = invalid
		logs.Reset()
		collector.processClusterNodes(nodes)
		families, err := reg.Gather()
		if err != nil {
			t.Fatalf("failed to gather metrics: %v", err)
		}
		metadata := metricFamilyByName(families, "redkey_nodes_metrics")
		if metadata == nil || len(metadata.GetMetric()) != len(nodes) {
			t.Fatalf("invalid ownership must not remove node metadata: %v", metadata)
		}
		assertGaugeValue(t, families, "redkey_node_slots_count", 1)
		counts := metricFamilyByName(families, "redkey_node_slots_count")
		if labels := metricLabels(counts.GetMetric()[0]); labels["nodeId"] != "node-b" {
			t.Fatalf("invalid node count was not removed: %v", labels)
		}
		if !strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), "nodeID=node-a") {
			t.Errorf("invalid ownership must produce a warning with node context, got %q", logs.String())
		}

		nodes[0].Slots = "0-4"
		collector.processClusterNodes(nodes)
		families, err = reg.Gather()
		if err != nil {
			t.Fatalf("failed to gather recovered metrics: %v", err)
		}
		counts = metricFamilyByName(families, "redkey_node_slots_count")
		if counts == nil || len(counts.GetMetric()) != len(nodes) {
			t.Fatalf("expected both counts after recovery, got %v", counts)
		}
		for _, metric := range counts.GetMetric() {
			if metricLabels(metric)["nodeId"] == "node-a" && metric.GetGauge().GetValue() != 5 {
				t.Errorf("expected recovered node count 5, got %f", metric.GetGauge().GetValue())
			}
		}
	}
}

func TestCollector_CollectClusterMetrics_EmitsHealthGauges(t *testing.T) {
	reg := prometheus.NewRegistry()
	rtConfig := config.NewRuntimeConfig()
	checker := &fakeHealthChecker{
		report: &health.Report{
			ClusterNodes: []redis.ClusterNode{{
				ID:      "node-1",
				IP:      "10.0.0.1",
				Flags:   "master",
				Slots:   "0-5460",
				Primary: "-",
				State:   "connected",
			}},
			MembershipOK:                  true,
			SlotsCoveredOK:                true,
			BalancedOK:                    false,
			ClusterCheckOK:                false,
			Healthy:                       false,
			ClusterCheckErrors:            []string{"err-a", "err-b"},
			ClusterCheckWarnings:          []string{"warn-a"},
			ClusterCheckCommandOutputCode: 1,
		},
	}

	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "test-cluster",
		namespace:     "default",
		manager:       NewMetricsManager(reg),
		healthChecker: checker,
		logger:        slog.Default(),
	}

	collector.collectClusterMetrics(context.Background(), []nodeInfo{{name: "test-cluster-0", addr: "node-0:6379"}, {name: "test-cluster-1", addr: "node-1:6379"}}, "secret")

	if checker.password != "secret" {
		t.Fatalf("expected password to be forwarded, got %q", checker.password)
	}
	if len(checker.nodes) != 2 {
		t.Fatalf("expected 2 nodes to be passed to checker, got %d", len(checker.nodes))
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather metrics: %v", err)
	}

	assertGaugeValue(t, families, "redkey_cluster_membership_ok", 1)
	assertGaugeValue(t, families, "redkey_cluster_slots_covered_ok", 1)
	assertGaugeValue(t, families, "redkey_cluster_balanced_ok", 0)
	assertGaugeValue(t, families, "redkey_cluster_healthy", 0)
	assertGaugeValue(t, families, "redkey_cluster_check_errors", 2)
	assertGaugeValue(t, families, "redkey_cluster_check_warnings", 1)
	assertGaugeValue(t, families, "redkey_cluster_check_command_output_code", 1)

	if metricFamilyByName(families, "redkey_nodes_metrics") == nil {
		t.Fatal("expected redkey_nodes_metrics to be emitted from cluster node report")
	}
	assertGaugeValue(t, families, "redkey_node_slots_count", 5461)
}

func TestCollector_CollectClusterMetrics_EmitsConservativeValuesOnCheckerError(t *testing.T) {
	reg := prometheus.NewRegistry()
	rtConfig := config.NewRuntimeConfig()
	checker := &fakeHealthChecker{
		report: &health.Report{ClusterCheckCommandOutputCode: -1},
		err:    errors.New("redis-cli unavailable"),
	}

	collector := &Collector{
		runtimeConfig: rtConfig,
		clusterName:   "test-cluster",
		namespace:     "default",
		manager:       NewMetricsManager(reg),
		healthChecker: checker,
		logger:        slog.Default(),
	}

	collector.collectClusterMetrics(context.Background(), []nodeInfo{{name: "test-cluster-0", addr: "node-0:6379"}}, "")

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather metrics: %v", err)
	}

	assertGaugeValue(t, families, "redkey_cluster_membership_ok", 0)
	assertGaugeValue(t, families, "redkey_cluster_slots_covered_ok", 0)
	assertGaugeValue(t, families, "redkey_cluster_balanced_ok", 0)
	assertGaugeValue(t, families, "redkey_cluster_healthy", 0)
	assertGaugeValue(t, families, "redkey_cluster_check_errors", 0)
	assertGaugeValue(t, families, "redkey_cluster_check_warnings", 0)
	assertGaugeValue(t, families, "redkey_cluster_check_command_output_code", -1)
}

func metricFamilyByName(families []*dto.MetricFamily, name string) *dto.MetricFamily {
	for _, family := range families {
		if family.GetName() == name {
			return family
		}
	}
	return nil
}

func assertGaugeValue(t *testing.T, families []*dto.MetricFamily, name string, expected float64) {
	t.Helper()
	family := metricFamilyByName(families, name)
	if family == nil {
		t.Fatalf("metric family %s not found", name)
	}
	if len(family.GetMetric()) != 1 {
		t.Fatalf("expected exactly 1 metric for %s, got %d", name, len(family.GetMetric()))
	}
	if value := family.GetMetric()[0].GetGauge().GetValue(); value != expected {
		t.Fatalf("expected %s=%f, got %f", name, expected, value)
	}
}
