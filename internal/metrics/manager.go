// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

// MetricsManager handles dynamic Prometheus gauge registration and updates.
// Metrics are registered lazily on first use; later updates reuse the same
// label keys because Prometheus requires a fixed label set per metric.
type MetricsManager struct {
	mu       sync.RWMutex
	metrics  map[string]*managedMetric
	registry prometheus.Registerer

	strMu sync.Mutex
	// strValues is the value that each string-valued series carries now, which is what tells that the
	// series of the previous value has to go when it changes.
	strValues map[stringSeries]string
}

// stringSeries identifies the series of a string-valued field of one node: the metric, the node and its labels.
type stringSeries struct {
	metric   string
	instance string
	labels   string
}

type managedMetric struct {
	gauge     *prometheus.GaugeVec
	labelKeys []string
}

// NewMetricsManager creates a MetricsManager using the given registerer.
func NewMetricsManager(registry prometheus.Registerer) *MetricsManager {
	return &MetricsManager{
		metrics:   make(map[string]*managedMetric),
		registry:  registry,
		strValues: make(map[stringSeries]string),
	}
}

// metricName normalises a metric key into a valid Prometheus metric name
// with a single redkey_ prefix.
func metricName(key string) string {
	normalized := strings.ReplaceAll(key, "-", "_")
	for {
		switch {
		case strings.HasPrefix(normalized, "redis_"):
			normalized = strings.TrimPrefix(normalized, "redis_")
		case strings.HasPrefix(normalized, "redkey_"):
			normalized = strings.TrimPrefix(normalized, "redkey_")
		default:
			return "redkey_" + normalized
		}
	}
}

// UpdateDynamicMetric registers or updates a dynamic metric.
// It merges primary labels with additionalLabels and ensures a consistent
// label order by sorting the unique keys.
func (m *MetricsManager) UpdateDynamicMetric(
	name string,
	labels, additionalLabels map[string]string,
	value float64,
) {
	mergedLabels, sortedKeys := mergeLabels(labels, additionalLabels)
	fullName := metricName(name)

	m.mu.RLock()
	metric, exists := m.metrics[fullName]
	m.mu.RUnlock()

	if !exists {
		m.mu.Lock()
		// Double-check after acquiring write lock.
		if metric, exists = m.metrics[fullName]; !exists {
			g := prometheus.NewGaugeVec(prometheus.GaugeOpts{
				Name: fullName,
				Help: fmt.Sprintf("Redis dynamic metric: %s", name),
			}, sortedKeys)
			m.registry.MustRegister(g)
			metric = &managedMetric{gauge: g, labelKeys: sortedKeys}
			m.metrics[fullName] = metric
		}
		m.mu.Unlock()
	}

	metric.gauge.With(labelsForKeys(mergedLabels, metric.labelKeys)).Set(value)
}

// UpdateDynamicMetricWithTime registers or updates a dynamic metric with SetToCurrentTime.
func (m *MetricsManager) UpdateDynamicMetricWithTime(
	name string,
	labels map[string]string,
	labelKeys []string,
) {
	fullName := metricName(name)
	sortedKeys := normalizeLabelKeys(labelKeys)

	m.mu.RLock()
	metric, exists := m.metrics[fullName]
	m.mu.RUnlock()

	if !exists {
		m.mu.Lock()
		if metric, exists = m.metrics[fullName]; !exists {
			g := prometheus.NewGaugeVec(prometheus.GaugeOpts{
				Name: fullName,
				Help: fmt.Sprintf("Redis dynamic metric: %s", name),
			}, sortedKeys)
			m.registry.MustRegister(g)
			metric = &managedMetric{gauge: g, labelKeys: sortedKeys}
			m.metrics[fullName] = metric
		}
		m.mu.Unlock()
	}

	metric.gauge.With(labelsForKeys(labels, metric.labelKeys)).SetToCurrentTime()
}

// UpdateStringMetric exposes a string-valued field as a gauge of -1 that carries the value in a label named
// after the field (redkey_version{redis_version="8.10.0"} -1). The value is part of the label set, so a new
// value is a new series: the series of the previous value of the same node is removed, or both would be
// exported until Robin restarted.
func (m *MetricsManager) UpdateStringMetric(name string, labels map[string]string, value string) {
	key := stringSeries{metric: metricName(name), instance: labels[labelInstanceId], labels: labelsKey(labels)}
	m.strMu.Lock()
	previous, seen := m.strValues[key]
	m.strValues[key] = value
	m.strMu.Unlock()

	if seen && previous != value {
		stale, _ := mergeLabels(labels, map[string]string{name: previous})
		m.DeleteMetricByLabels(name, stale)
	}
	m.UpdateDynamicMetric(name, labels, map[string]string{name: value}, -1)
}

// DeleteInstance removes every series of one node, the ones of every metric that carries its instance label: what a node
// that no longer exists leaves behind. Metrics without that label (the ones of the cluster) are not touched.
func (m *MetricsManager) DeleteInstance(instance string) {
	m.mu.RLock()
	for _, metric := range m.metrics {
		if slices.Contains(metric.labelKeys, labelInstanceId) {
			metric.gauge.DeletePartialMatch(prometheus.Labels{labelInstanceId: instance})
		}
	}
	m.mu.RUnlock()

	m.strMu.Lock()
	defer m.strMu.Unlock()
	for key := range m.strValues {
		if key.instance == instance {
			delete(m.strValues, key)
		}
	}
}

// forgetStringSeries drops what UpdateStringMetric remembers about a metric, or about all of them when
// metric is empty.
func (m *MetricsManager) forgetStringSeries(metric string) {
	m.strMu.Lock()
	defer m.strMu.Unlock()
	if metric == "" {
		clear(m.strValues)
		return
	}
	for key := range m.strValues {
		if key.metric == metric {
			delete(m.strValues, key)
		}
	}
}

// labelsKey renders a label set as a string that does not depend on the order of the map.
func labelsKey(labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(labels[k])
		b.WriteByte(0)
	}
	return b.String()
}

// ResetMetrics resets all registered metric vectors.
func (m *MetricsManager) ResetMetrics() {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, metric := range m.metrics {
		metric.gauge.Reset()
	}
	m.forgetStringSeries("")
}

// ResetMetricByName resets a single metric vector by its raw name,
// removing all label combinations. This prevents stale time series from
// accumulating when label values (e.g. node state) change between cycles.
func (m *MetricsManager) ResetMetricByName(name string) {
	fullName := metricName(name)
	m.mu.RLock()
	metric, exists := m.metrics[fullName]
	m.mu.RUnlock()
	if exists {
		metric.gauge.Reset()
	}
	m.forgetStringSeries(fullName)
}

// DeleteMetricByLabels removes one label combination without resetting other samples.
func (m *MetricsManager) DeleteMetricByLabels(name string, labels map[string]string) {
	fullName := metricName(name)
	m.mu.RLock()
	metric, exists := m.metrics[fullName]
	m.mu.RUnlock()
	if exists {
		metric.gauge.Delete(labelsForKeys(labels, metric.labelKeys))
	}
}

// ResetRegistry resets the underlying registry and clears registered metric
// descriptors. It returns false when the registerer cannot be reset.
func (m *MetricsManager) ResetRegistry() bool {
	resetter, ok := m.registry.(interface{ Reset() })
	if !ok {
		return false
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	resetter.Reset()
	m.metrics = make(map[string]*managedMetric)
	m.forgetStringSeries("")
	return true
}

// mergeLabels merges two label maps and returns the combined map with sorted keys.
func mergeLabels(a, b map[string]string) (prometheus.Labels, []string) {
	merged := make(prometheus.Labels, len(a)+len(b))
	maps.Copy(merged, a)
	maps.Copy(merged, b)

	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	return merged, keys
}

func normalizeLabelKeys(keys []string) []string {
	normalized := append([]string{}, keys...)
	sort.Strings(normalized)

	write := 0
	for _, key := range normalized {
		if write > 0 && normalized[write-1] == key {
			continue
		}
		normalized[write] = key
		write++
	}

	return normalized[:write]
}

func labelsForKeys(labels map[string]string, labelKeys []string) prometheus.Labels {
	labelMap := make(prometheus.Labels, len(labelKeys))
	for _, k := range labelKeys {
		labelMap[k] = labels[k]
	}
	return labelMap
}
