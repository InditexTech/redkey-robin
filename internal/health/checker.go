// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/inditextech/redkey-robin/internal/redis"
)

const (
	clusterTotalSlots       = 16384
	unbalancedThresholdPct  = 2
	defaultClusterCheckCode = -1
)

var membershipFailFlags = map[string]struct{}{
	"fail":      {},
	"fail?":     {},
	"handshake": {},
	"noaddr":    {},
	"pfail":     {},
}

// unservedOwnerFlags are the flags that make the slots of their primary not served: Redis prints `fail?` for a node it
// suspects (PFAIL) and `fail` once the cluster agrees, and never marks a node without an address (`noaddr`) as failing.
var unservedOwnerFlags = map[string]struct{}{
	"fail":   {},
	"fail?":  {},
	"pfail":  {},
	"noaddr": {},
}

// SlotOwnerIssue is a primary that owns slots in the seed's view and is flagged failing or without an address: its slots
// are assigned, but no node serves them.
type SlotOwnerIssue struct {
	ID string
	// IP is the address of the node in the seed's view, empty when it has none.
	IP    string
	Slots []redis.SlotRange
	// NoAddr is true when the node has no address (`noaddr`), false when it is flagged failing.
	NoAddr bool
	// Pod is true when its IP is the address of a pod of the cluster: false for a node whose pod is gone.
	Pod bool
}

// Node identifies a cluster node that should participate in the health check.
type Node struct {
	Name string
	Addr string
}

// ClusterClient is the cluster-level Redis interface required by the checker.
type ClusterClient interface {
	GetClusterInfo(ctx context.Context) (*redis.ClusterInfo, error)
	GetClusterNodes(ctx context.Context) ([]redis.ClusterNode, error)
	GetReplicaLink(ctx context.Context) (redis.ReplicaLink, error)
	ClusterCheck(ctx context.Context) (*redis.ClusterCheckResult, error)
	ClusterReplicate(ctx context.Context, primaryID string) error
	Close() error
}

// ClientFactory builds cluster clients for a node address.
type ClientFactory func(addr, password string) ClusterClient

// Report contains the reusable cluster health evaluation.
type Report struct {
	ClusterInfo  *redis.ClusterInfo
	ClusterNodes []redis.ClusterNode

	MembershipOK bool
	// SlotsCoveredOK is true when every slot is owned by one primary that serves it: UncoveredSlots and
	// UnservedOwners are empty and no slot has two owners.
	SlotsCoveredOK bool
	// UncoveredSlots are the slots that no primary owns in the seed's view.
	UncoveredSlots []redis.SlotRange
	// UnservedOwners are the primaries that own slots and are flagged failing or without an address in the seed's
	// view. `cluster_state` counts the slots of a node that is only suspected (`fail?`) or has no address as served.
	UnservedOwners  []SlotOwnerIssue
	ReplicaSpreadOK bool
	// ReplicaLinksOK is true when every replica has its link to its primary up, that is, holds a
	// complete copy of its shard. ReplicaSpreadOK only says the replicas are attached to the right
	// primaries; a replica that never connected, or follows an address its primary left, passes it.
	ReplicaLinksOK   bool
	BalancedOK       bool
	ClusterCheckOK   bool
	Healthy          bool
	UnlinkedReplicas []ReplicaIssue

	ClusterCheckErrors            []string
	ClusterCheckWarnings          []string
	ClusterCheckCommandOutputCode int
}

// Checker computes cluster health using go-redis for structural checks and redis-cli for cluster check.
type Checker struct {
	logger       *slog.Logger
	newClient    ClientFactory
	probeTimeout time.Duration

	// clients caches cluster clients by address to avoid creating/destroying
	// connections every health check cycle.
	clients         map[string]ClusterClient
	clientsPassword string
}

// NewChecker creates a reusable cluster health checker.
func NewChecker(logger *slog.Logger, newClient ClientFactory, probeTimeout time.Duration) *Checker {
	if logger == nil {
		logger = slog.Default()
	}
	if newClient == nil {
		panic("health checker requires a client factory")
	}
	if probeTimeout <= 0 {
		probeTimeout = 5 * time.Second
	}
	return &Checker{
		logger:       logger,
		newClient:    newClient,
		probeTimeout: probeTimeout,
		clients:      make(map[string]ClusterClient),
	}
}

// Check computes the current cluster health report.
func (c *Checker) Check(ctx context.Context, nodes []Node, password string, desiredPrimaries, desiredReplicasPerPrimary int) (*Report, error) {
	report := &Report{ClusterCheckCommandOutputCode: defaultClusterCheckCode}
	if len(nodes) == 0 {
		return report, fmt.Errorf("no nodes provided for cluster health check")
	}

	c.reconcileClients(nodes, password)

	seed, err := c.selectSeed(ctx, nodes, password)
	if err != nil {
		return report, err
	}

	report.ClusterInfo = seed.clusterInfo
	report.ClusterNodes = seed.clusterNodes
	report.ClusterCheckCommandOutputCode = seed.clusterCheck.CommandCodeOutput
	report.ClusterCheckErrors = append(report.ClusterCheckErrors, seed.clusterCheck.Errors...)
	report.ClusterCheckWarnings = append(report.ClusterCheckWarnings, seed.clusterCheck.Warnings...)
	report.ClusterCheckOK = seed.clusterCheck.CommandCodeOutput == 0

	report.MembershipOK = c.checkMembership(ctx, nodes, password, seed.clusterNodes)
	report.SlotsCoveredOK, report.UncoveredSlots, report.UnservedOwners = slotCoverage(seed.clusterNodes, nodeHosts(nodes))
	report.ReplicaSpreadOK = replicaSpreadOK(seed.clusterNodes, desiredPrimaries, desiredReplicasPerPrimary)
	report.ReplicaLinksOK, report.UnlinkedReplicas = c.checkReplicaLinks(ctx, nodes, password, seed.clusterNodes)
	report.BalancedOK = balanced(seed.clusterNodes)
	report.Healthy = report.MembershipOK && report.SlotsCoveredOK && report.ReplicaSpreadOK &&
		report.ReplicaLinksOK && report.BalancedOK && report.ClusterCheckOK

	return report, seed.partialErr
}

// reconcileClients closes cached clients for nodes that disappeared or when the
// password has changed, ensuring we don't hold stale connections.
func (c *Checker) reconcileClients(currentNodes []Node, password string) {
	// If password changed, close all cached clients.
	if c.clientsPassword != password {
		c.CloseAll()
		c.clients = make(map[string]ClusterClient)
		c.clientsPassword = password
		return
	}

	// Build set of current node addresses.
	currentAddrs := make(map[string]struct{}, len(currentNodes))
	for _, node := range currentNodes {
		currentAddrs[node.Addr] = struct{}{}
	}

	// Close clients for nodes that no longer exist.
	for addr, client := range c.clients {
		if _, exists := currentAddrs[addr]; !exists {
			if err := client.Close(); err != nil {
				c.logger.Debug("Error closing stale health check client", "addr", addr, "error", err)
			}
			delete(c.clients, addr)
		}
	}
}

// getOrCreateClient returns a cached client for the given address,
// creating a new one if necessary.
func (c *Checker) getOrCreateClient(addr, password string) ClusterClient {
	if client, exists := c.clients[addr]; exists {
		return client
	}
	client := c.newClient(addr, password)
	c.clients[addr] = client
	return client
}

// discardClient closes and removes a cached client (e.g. after a connection error).
func (c *Checker) discardClient(addr string) {
	if client, exists := c.clients[addr]; exists {
		if err := client.Close(); err != nil {
			c.logger.Debug("Error closing discarded health check client", "addr", addr, "error", err)
		}
		delete(c.clients, addr)
	}
}

// CloseAll closes all cached clients. Should be called on shutdown.
func (c *Checker) CloseAll() {
	for addr, client := range c.clients {
		if err := client.Close(); err != nil {
			c.logger.Debug("Error closing health check client on shutdown", "addr", addr, "error", err)
		}
		delete(c.clients, addr)
	}
}

type seedProbe struct {
	clusterInfo  *redis.ClusterInfo
	clusterNodes []redis.ClusterNode
	clusterCheck *redis.ClusterCheckResult
	partialErr   error
}

func (c *Checker) selectSeed(ctx context.Context, nodes []Node, password string) (*seedProbe, error) {
	var structuralSeed *seedProbe
	var lastErr error

	for _, node := range nodes {
		probe, err := c.probeNode(ctx, node.Addr, password)
		if err != nil {
			if probe != nil {
				// The node answered CLUSTER INFO and CLUSTER NODES and what failed is redis-cli --cluster check,
				// which opens a connection to every node that the cluster lists: it fails or times out the same way
				// from any of them when one of those does not answer, as a pod that was just lost does not. Trying
				// the others would cost one probeTimeout each (30 s with six nodes, redkey-robin#128) for the same
				// failure, so the structural view of this node is the seed.
				if structuralSeed == nil {
					structuralSeed = probe
					structuralSeed.partialErr = err
				}
				break
			}
			lastErr = err
			continue
		}

		if structuralSeed == nil {
			structuralSeed = probe
		}

		if probe.clusterCheck != nil {
			return probe, nil
		}
	}

	if structuralSeed != nil {
		return structuralSeed, nil
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("no reachable cluster node found")
	}
	return nil, lastErr
}

func (c *Checker) probeNode(ctx context.Context, addr, password string) (*seedProbe, error) {
	client := c.getOrCreateClient(addr, password)

	probeCtx, cancel := context.WithTimeout(ctx, c.probeTimeout)
	defer cancel()

	clusterInfo, err := client.GetClusterInfo(probeCtx)
	if err != nil {
		c.discardClient(addr)
		return nil, err
	}

	clusterNodes, err := client.GetClusterNodes(probeCtx)
	if err != nil {
		c.discardClient(addr)
		return nil, err
	}

	probe := &seedProbe{
		clusterInfo:  clusterInfo,
		clusterNodes: clusterNodes,
		clusterCheck: &redis.ClusterCheckResult{CommandCodeOutput: defaultClusterCheckCode},
	}

	clusterCheck, err := client.ClusterCheck(probeCtx)
	if err != nil {
		return probe, err
	}

	probe.clusterCheck = clusterCheck
	return probe, nil
}

func (c *Checker) checkMembership(ctx context.Context, nodes []Node, password string, seedNodes []redis.ClusterNode) bool {
	seedIDs, ok := visibleNodeIDs(seedNodes)
	if !ok || len(seedIDs) != len(nodes) {
		return false
	}

	for _, node := range nodes {
		client := c.getOrCreateClient(node.Addr, password)
		probeCtx, cancel := context.WithTimeout(ctx, c.probeTimeout)
		clusterNodes, err := client.GetClusterNodes(probeCtx)
		cancel()
		if err != nil {
			c.discardClient(node.Addr)
			c.logger.Debug("Membership check failed to read CLUSTER NODES", "addr", node.Addr, "error", err)
			return false
		}

		visibleIDs, ok := visibleNodeIDs(clusterNodes)
		if !ok || len(visibleIDs) != len(nodes) {
			return false
		}
		if !maps.Equal(seedIDs, visibleIDs) {
			return false
		}
	}

	return true
}

func visibleNodeIDs(nodes []redis.ClusterNode) (map[string]struct{}, bool) {
	ids := make(map[string]struct{}, len(nodes))
	for _, node := range nodes {
		if node.ID == "" {
			return nil, false
		}
		if node.State != "connected" {
			return nil, false
		}
		if hasFailingFlag(node.Flags) {
			return nil, false
		}
		ids[node.ID] = struct{}{}
	}
	return ids, true
}

func hasFailingFlag(flags string) bool {
	return hasAnyFlag(flags, membershipFailFlags)
}

func splitFlags(flags string) []string {
	parts := strings.Split(flags, ",")
	filtered := parts[:0]
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		filtered = append(filtered, part)
	}
	return filtered
}

// slotCoverage reports whether every slot is owned by exactly one primary that serves it, the slots that no primary
// owns, and the primaries that own slots but are flagged failing or without an address. podIPs are the addresses of
// the pods of the cluster, which tell an owner whose pod is gone. A slot field that cannot be parsed or a slot with
// two owners makes it false.
func slotCoverage(nodes []redis.ClusterNode, podIPs map[string]struct{}) (bool, []redis.SlotRange, []SlotOwnerIssue) {
	var owners [clusterTotalSlots]int
	ok := true
	var unserved []SlotOwnerIssue
	for _, node := range nodes {
		if !isPrimary(node) {
			continue
		}
		ranges, err := redis.ParseOwnedSlotRanges(node.Slots)
		if err != nil {
			ok = false
			continue
		}
		for _, rng := range ranges {
			for s := rng.Start; s <= rng.End; s++ {
				owners[s]++
				if owners[s] > 1 {
					ok = false
				}
			}
		}
		if len(ranges) == 0 || !hasAnyFlag(node.Flags, unservedOwnerFlags) {
			continue
		}
		_, pod := podIPs[node.IP]
		unserved = append(unserved, SlotOwnerIssue{
			ID:     node.ID,
			IP:     node.IP,
			Slots:  ranges,
			NoAddr: hasAnyFlag(node.Flags, map[string]struct{}{"noaddr": {}}),
			Pod:    node.IP != "" && pod,
		})
	}

	var uncovered []redis.SlotRange
	for s := 0; s < clusterTotalSlots; s++ {
		if owners[s] > 0 {
			continue
		}
		if n := len(uncovered); n > 0 && uncovered[n-1].End == s-1 {
			uncovered[n-1].End = s
		} else {
			uncovered = append(uncovered, redis.SlotRange{Start: s, End: s})
		}
	}
	return ok && len(uncovered) == 0 && len(unserved) == 0, uncovered, unserved
}

// nodeHosts returns the hosts of the addresses of the nodes.
func nodeHosts(nodes []Node) map[string]struct{} {
	ips := make(map[string]struct{}, len(nodes))
	for _, n := range nodes {
		host, _, err := net.SplitHostPort(n.Addr)
		if err != nil {
			host = n.Addr
		}
		ips[host] = struct{}{}
	}
	return ips
}

// hasAnyFlag reports whether the CLUSTER NODES flags contain any of the given ones.
func hasAnyFlag(flags string, want map[string]struct{}) bool {
	for _, flag := range splitFlags(flags) {
		if _, ok := want[flag]; ok {
			return true
		}
	}
	return false
}

func balanced(nodes []redis.ClusterNode) bool {
	primaryCounts := make([]int, 0)
	for _, node := range nodes {
		if !isPrimary(node) {
			continue
		}
		parsed, err := redis.ParseOwnedSlotRanges(node.Slots)
		if err != nil {
			return false
		}
		slotCount := redis.CountSlots(parsed)
		if slotCount == 0 {
			return false
		}
		primaryCounts = append(primaryCounts, slotCount)
	}

	if len(primaryCounts) == 0 {
		return false
	}

	slotsPerPrimary := int(math.Ceil(float64(clusterTotalSlots) / float64(len(primaryCounts))))
	maximumSlots := slotsPerPrimary + (slotsPerPrimary*unbalancedThresholdPct)/100
	minimumSlots := slotsPerPrimary - (slotsPerPrimary*unbalancedThresholdPct)/100

	for _, slotCount := range primaryCounts {
		if slotCount < minimumSlots || slotCount > maximumSlots {
			return false
		}
	}

	return true
}

func isPrimary(node redis.ClusterNode) bool {
	flags := splitFlags(node.Flags)
	return slicesContains(flags, "master")
}

func slicesContains(values []string, expected string) bool {
	return slices.Contains(values, expected)
}

// replicaSpreadOK validates that the cluster's replica topology is correct:
// - The number of active primaries matches desiredPrimaries
// - Each primary has exactly desiredReplicasPerPrimary replicas
// - No replica points to another replica (no chaining)
// - No replica points to an unknown primary (no orphans)
func replicaSpreadOK(nodes []redis.ClusterNode, desiredPrimaries, desiredReplicasPerPrimary int) bool {
	if desiredReplicasPerPrimary == 0 {
		// No replicas expected; just verify no replicas exist.
		return !slices.ContainsFunc(nodes, isReplica)
	}

	// Collect primaries and replicas.
	primaryIDs := make(map[string]struct{})
	var replicas []redis.ClusterNode
	for _, node := range nodes {
		if isPrimary(node) {
			primaryIDs[node.ID] = struct{}{}
		} else if isReplica(node) {
			replicas = append(replicas, node)
		}
	}

	// Check primary count matches desired.
	if len(primaryIDs) != desiredPrimaries {
		return false
	}

	// Count replicas per primary and validate assignments.
	replicaCount := make(map[string]int)
	for _, replica := range replicas {
		primaryID := replica.Primary
		// Orphaned replica: points to unknown primary.
		if _, exists := primaryIDs[primaryID]; !exists {
			return false
		}
		replicaCount[primaryID]++
	}

	// Each primary must have exactly desiredReplicasPerPrimary replicas.
	for id := range primaryIDs {
		if replicaCount[id] != desiredReplicasPerPrimary {
			return false
		}
	}

	return true
}

func isReplica(node redis.ClusterNode) bool {
	flags := splitFlags(node.Flags)
	return slicesContains(flags, "slave")
}

// ReplicaSpreadOK reports whether the cluster's primary/replica distribution matches the
// desired topology: exactly desiredPrimaries active primaries, each with exactly
// desiredReplicasPerPrimary replicas, and no orphaned or chained replicas. It is the
// exported entry point used by the operation reconcilers to validate topology at the end
// of scaling and upgrade operations, mirroring the check the health reconciler runs in the
// steady state.
func ReplicaSpreadOK(nodes []redis.ClusterNode, desiredPrimaries, desiredReplicasPerPrimary int) bool {
	return replicaSpreadOK(nodes, desiredPrimaries, desiredReplicasPerPrimary)
}
