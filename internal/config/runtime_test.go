// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"sync"
	"testing"
	"time"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
)

func TestNewRuntimeConfig_Defaults(t *testing.T) {
	rc := NewRuntimeConfig()

	if rc.ReconcilerInterval() != 30*time.Second {
		t.Fatalf("expected reconciler interval 30s, got %v", rc.ReconcilerInterval())
	}
	if rc.ReconcilerIntervalOnError() != 10*time.Second {
		t.Fatalf("expected reconciler error interval 10s, got %v", rc.ReconcilerIntervalOnError())
	}
	if rc.ReconcilerIntervalOnWait() != 10*time.Second {
		t.Fatalf("expected reconciler wait interval 10s, got %v", rc.ReconcilerIntervalOnWait())
	}
	if rc.MetricsInterval() != 60*time.Second {
		t.Fatalf("expected metrics interval 60s, got %v", rc.MetricsInterval())
	}
	keys := rc.RedisInfoKeys()
	if len(keys) != len(DefaultRedisInfoKeys) {
		t.Fatalf("expected %d redis info keys, got %d", len(DefaultRedisInfoKeys), len(keys))
	}
	cc := rc.ClusterConfig()
	if cc.ConnectionMaxRetries != 10 {
		t.Fatalf("expected connectionMaxRetries 10, got %d", cc.ConnectionMaxRetries)
	}
	if cc.ConnectionBackOffSeconds != 10 {
		t.Fatalf("expected connectionBackOffSeconds 10, got %d", cc.ConnectionBackOffSeconds)
	}
}

func TestSetFromRobinConfig_Nil(t *testing.T) {
	rc := NewRuntimeConfig()
	rc.SetFromRobinConfig(nil)
	// Should not panic, values should remain defaults.
	if rc.ReconcilerInterval() != 30*time.Second {
		t.Fatalf("expected default interval after nil config")
	}
	if rc.ReconcilerIntervalOnError() != 10*time.Second {
		t.Fatalf("expected default error interval after nil config")
	}
	if rc.ReconcilerIntervalOnWait() != 10*time.Second {
		t.Fatalf("expected default wait interval after nil config")
	}
}

func TestSetFromRobinConfig_AllFields(t *testing.T) {
	rc := NewRuntimeConfig()
	cfg := &redisv1.RobinConfig{
		Reconciler: &redisv1.RobinConfigReconciler{
			IntervalSeconds:        new(5),
			IntervalOnErrorSeconds: new(7),
			IntervalOnWaitSeconds:  new(11),
		},
		Cluster: &redisv1.RobinConfigCluster{
			ConnectionMaxRetries:     new(3),
			ConnectionBackOffSeconds: new(2),
		},
		Metrics: &redisv1.RobinConfigMetrics{
			CollectionIntervalSeconds: new(15),
			RedisInfoKeys:             []string{"used_memory", "connected_clients"},
		},
	}

	rc.SetFromRobinConfig(cfg)

	if rc.ReconcilerInterval() != 5*time.Second {
		t.Fatalf("expected reconciler interval 5s, got %v", rc.ReconcilerInterval())
	}
	if rc.ReconcilerIntervalOnError() != 7*time.Second {
		t.Fatalf("expected reconciler error interval 7s, got %v", rc.ReconcilerIntervalOnError())
	}
	if rc.ReconcilerIntervalOnWait() != 11*time.Second {
		t.Fatalf("expected reconciler wait interval 11s, got %v", rc.ReconcilerIntervalOnWait())
	}
	if rc.MetricsInterval() != 15*time.Second {
		t.Fatalf("expected metrics interval 15s, got %v", rc.MetricsInterval())
	}
	keys := rc.RedisInfoKeys()
	if len(keys) != 2 || keys[0] != "used_memory" || keys[1] != "connected_clients" {
		t.Fatalf("expected [used_memory connected_clients], got %v", keys)
	}
	cc := rc.ClusterConfig()
	if cc.ConnectionMaxRetries != 3 {
		t.Fatalf("expected connectionMaxRetries 3, got %d", cc.ConnectionMaxRetries)
	}
	if cc.ConnectionBackOffSeconds != 2 {
		t.Fatalf("expected connectionBackOffSeconds 2, got %d", cc.ConnectionBackOffSeconds)
	}
}

func TestSetFromRobinConfig_PartialFields(t *testing.T) {
	rc := NewRuntimeConfig()
	// Only set reconciler interval, leave the rest untouched.
	cfg := &redisv1.RobinConfig{
		Reconciler: &redisv1.RobinConfigReconciler{
			IntervalSeconds: new(10),
		},
	}

	rc.SetFromRobinConfig(cfg)

	if rc.ReconcilerInterval() != 10*time.Second {
		t.Fatalf("expected reconciler interval 10s, got %v", rc.ReconcilerInterval())
	}
	if rc.ReconcilerIntervalOnError() != 10*time.Second {
		t.Fatalf("expected default error interval, got %v", rc.ReconcilerIntervalOnError())
	}
	if rc.ReconcilerIntervalOnWait() != 10*time.Second {
		t.Fatalf("expected default wait interval, got %v", rc.ReconcilerIntervalOnWait())
	}
	// Metrics should retain default.
	if rc.MetricsInterval() != 60*time.Second {
		t.Fatalf("expected default metrics interval, got %v", rc.MetricsInterval())
	}
}

func TestSetFromRobinConfig_ResetsReconcilerIntervalsToBootstrap(t *testing.T) {
	rc := NewRuntimeConfigWithReconcilerIntervals(13*time.Second, 17*time.Second, 19*time.Second)
	rc.SetFromRobinConfig(&redisv1.RobinConfig{
		Reconciler: &redisv1.RobinConfigReconciler{
			IntervalSeconds:        new(5),
			IntervalOnErrorSeconds: new(7),
			IntervalOnWaitSeconds:  new(11),
		},
	})

	rc.SetFromRobinConfig(&redisv1.RobinConfig{
		Reconciler: &redisv1.RobinConfigReconciler{
			IntervalSeconds: new(23),
		},
	})

	if rc.ReconcilerInterval() != 23*time.Second {
		t.Fatalf("expected reconciler interval 23s, got %v", rc.ReconcilerInterval())
	}
	if rc.ReconcilerIntervalOnError() != 17*time.Second {
		t.Fatalf("expected bootstrap error interval 17s, got %v", rc.ReconcilerIntervalOnError())
	}
	if rc.ReconcilerIntervalOnWait() != 19*time.Second {
		t.Fatalf("expected bootstrap wait interval 19s, got %v", rc.ReconcilerIntervalOnWait())
	}
}

func TestSetTopology(t *testing.T) {
	rc := NewRuntimeConfig()
	rc.SetTopology(3, 1)

	topo := rc.AppliedTopology()
	if topo.Primaries != 3 || topo.ReplicasPerPrimary != 1 {
		t.Fatalf("expected topology 3/1, got %d/%d", topo.Primaries, topo.ReplicasPerPrimary)
	}
}

func TestRedisInfoKeys_ReturnsCopy(t *testing.T) {
	rc := NewRuntimeConfig()
	keys := rc.RedisInfoKeys()
	keys[0] = "modified"

	// Original should not be modified.
	original := rc.RedisInfoKeys()
	if original[0] == "modified" {
		t.Fatal("RedisInfoKeys returned a reference instead of a copy")
	}
}

func TestSetAuthSecret(t *testing.T) {
	rc := NewRuntimeConfig()

	// Default should be empty.
	if rc.AuthSecret() != "" {
		t.Fatalf("expected empty auth secret, got %q", rc.AuthSecret())
	}

	// Set a secret name.
	rc.SetAuthSecret("my-redis-secret")
	if rc.AuthSecret() != "my-redis-secret" {
		t.Fatalf("expected 'my-redis-secret', got %q", rc.AuthSecret())
	}

	// Change to a different secret.
	rc.SetAuthSecret("new-secret")
	if rc.AuthSecret() != "new-secret" {
		t.Fatalf("expected 'new-secret', got %q", rc.AuthSecret())
	}

	// Clear the secret (disable auth).
	rc.SetAuthSecret("")
	if rc.AuthSecret() != "" {
		t.Fatalf("expected empty after clear, got %q", rc.AuthSecret())
	}
}

func TestSetFromRobinConfig_DoesNotAffectAuthSecret(t *testing.T) {
	rc := NewRuntimeConfig()
	rc.SetAuthSecret("keep-this")

	// SetFromRobinConfig should not touch authSecret.
	cfg := &redisv1.RobinConfig{
		Reconciler: &redisv1.RobinConfigReconciler{
			IntervalSeconds: new(5),
		},
	}
	rc.SetFromRobinConfig(cfg)

	if rc.AuthSecret() != "keep-this" {
		t.Fatalf("expected auth secret unchanged, got %q", rc.AuthSecret())
	}
}

func TestConcurrentAccess(t *testing.T) {
	rc := NewRuntimeConfig()
	var wg sync.WaitGroup

	// Writer goroutine for RobinConfig.
	wg.Go(func() {
		for i := range 100 {
			cfg := &redisv1.RobinConfig{
				Reconciler: &redisv1.RobinConfigReconciler{
					IntervalSeconds: new(i + 1),
				},
			}
			rc.SetFromRobinConfig(cfg)
		}
	})

	// Writer goroutine for auth secret.
	wg.Go(func() {
		for i := range 100 {
			if i%2 == 0 {
				rc.SetAuthSecret("secret-a")
			} else {
				rc.SetAuthSecret("secret-b")
			}
		}
	})

	// Writer goroutine for topology.
	wg.Go(func() {
		for i := range 100 {
			rc.SetTopology(int32(i%5+1), int32(i%3))
		}
	})

	// Reader goroutines.
	for range 5 {
		wg.Go(func() {
			for range 100 {
				_ = rc.ReconcilerInterval()
				_ = rc.ReconcilerIntervalOnError()
				_ = rc.ReconcilerIntervalOnWait()
				_ = rc.MetricsInterval()
				_ = rc.RedisInfoKeys()
				_ = rc.ClusterConfig()
				_ = rc.AppliedTopology()
				_ = rc.AuthSecret()
				_ = rc.MetricsLabels()
			}
		})
	}

	wg.Wait()
}

func TestMetricsLabels_Default(t *testing.T) {
	rc := NewRuntimeConfig()
	labels := rc.MetricsLabels()
	if labels != nil {
		t.Fatalf("expected nil default metricsLabels, got %v", labels)
	}
}

func TestMetricsLabels_SetFromRobinConfig(t *testing.T) {
	rc := NewRuntimeConfig()
	cfg := &redisv1.RobinConfig{
		Metrics: &redisv1.RobinConfigMetrics{
			MetricsLabels: map[string]string{
				"tenant":      "global",
				"environment": "production",
				"domain":      "commerce",
			},
		},
	}

	rc.SetFromRobinConfig(cfg)

	labels := rc.MetricsLabels()
	if len(labels) != 3 {
		t.Fatalf("expected 3 labels, got %d", len(labels))
	}
	if labels["tenant"] != "global" {
		t.Fatalf("expected tenant=global, got %s", labels["tenant"])
	}
	if labels["environment"] != "production" {
		t.Fatalf("expected environment=production, got %s", labels["environment"])
	}
	if labels["domain"] != "commerce" {
		t.Fatalf("expected domain=commerce, got %s", labels["domain"])
	}
}

func TestMetricsLabels_ReturnsCopy(t *testing.T) {
	rc := NewRuntimeConfig()
	cfg := &redisv1.RobinConfig{
		Metrics: &redisv1.RobinConfigMetrics{
			MetricsLabels: map[string]string{"key": "value"},
		},
	}
	rc.SetFromRobinConfig(cfg)

	labels := rc.MetricsLabels()
	labels["key"] = "modified"

	// Original should not be modified.
	original := rc.MetricsLabels()
	if original["key"] == "modified" {
		t.Fatal("MetricsLabels returned a reference instead of a copy")
	}
}

func TestMetricsLabels_NilDoesNotOverwrite(t *testing.T) {
	rc := NewRuntimeConfig()

	// Set initial labels.
	cfg1 := &redisv1.RobinConfig{
		Metrics: &redisv1.RobinConfigMetrics{
			MetricsLabels: map[string]string{"tenant": "global"},
		},
	}
	rc.SetFromRobinConfig(cfg1)

	// Apply config without MetricsLabels (nil) — should not clear.
	cfg2 := &redisv1.RobinConfig{
		Metrics: &redisv1.RobinConfigMetrics{
			CollectionIntervalSeconds: new(30),
		},
	}
	rc.SetFromRobinConfig(cfg2)

	labels := rc.MetricsLabels()
	if labels["tenant"] != "global" {
		t.Fatalf("expected labels preserved when nil, got %v", labels)
	}
}

func TestRebalanceTimeout_Default(t *testing.T) {
	rc := NewRuntimeConfig()
	if rc.RebalanceTimeout() != 600*time.Second {
		t.Fatalf("expected default rebalance timeout 600s, got %v", rc.RebalanceTimeout())
	}
}

func TestRebalanceTimeout_SetFromRobinConfig(t *testing.T) {
	rc := NewRuntimeConfig()
	cfg := &redisv1.RobinConfig{
		Cluster: &redisv1.RobinConfigCluster{
			RebalanceTimeoutSeconds: new(300),
		},
	}
	rc.SetFromRobinConfig(cfg)
	if rc.RebalanceTimeout() != 300*time.Second {
		t.Fatalf("expected rebalance timeout 300s, got %v", rc.RebalanceTimeout())
	}
}

func TestRebalanceTimeout_NilKeepsDefault(t *testing.T) {
	rc := NewRuntimeConfig()
	cfg := &redisv1.RobinConfig{
		Cluster: &redisv1.RobinConfigCluster{
			ConnectionMaxRetries: new(5),
		},
	}
	rc.SetFromRobinConfig(cfg)
	// RebalanceTimeoutSeconds not set → should keep default
	if rc.RebalanceTimeout() != 600*time.Second {
		t.Fatalf("expected rebalance timeout to remain 600s, got %v", rc.RebalanceTimeout())
	}
}

func TestNoProgressThreshold_DefaultsToAnHourAndSurvivesARobinConfig(t *testing.T) {
	rc := NewRuntimeConfig()
	if rc.NoProgressThreshold() != time.Hour {
		t.Fatalf("expected no-progress threshold 1h, got %v", rc.NoProgressThreshold())
	}

	rc.SetNoProgressThreshold(45 * time.Minute)
	rc.SetFromRobinConfig(&redisv1.RobinConfig{Cluster: &redisv1.RobinConfigCluster{ConnectionMaxRetries: new(5)}})
	rc.SetFromRobinConfig(nil)

	if rc.NoProgressThreshold() != 45*time.Minute {
		t.Fatalf("a RobinConfig reset the bootstrap threshold to %v", rc.NoProgressThreshold())
	}
}

func TestNoProgressThresholdFor_TheConfigurationWinsAndTheFlagIsTheDefault(t *testing.T) {
	rc := NewRuntimeConfig()
	rc.SetNoProgressThreshold(45 * time.Minute)

	for name, tc := range map[string]struct {
		cfg  *redisv1.RobinConfig
		want time.Duration
	}{
		"no RobinConfig":    {nil, 45 * time.Minute},
		"no reconciler":     {&redisv1.RobinConfig{}, 45 * time.Minute},
		"field omitted":     {&redisv1.RobinConfig{Reconciler: &redisv1.RobinConfigReconciler{IntervalSeconds: new(5)}}, 45 * time.Minute},
		"a value":           {&redisv1.RobinConfig{Reconciler: &redisv1.RobinConfigReconciler{NoProgressThresholdSeconds: new(7200)}}, 2 * time.Hour},
		"zero turns it off": {&redisv1.RobinConfig{Reconciler: &redisv1.RobinConfigReconciler{NoProgressThresholdSeconds: new(0)}}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			if got := rc.NoProgressThresholdFor(tc.cfg); got != tc.want {
				t.Fatalf("threshold %v, want %v", got, tc.want)
			}
		})
	}
}
