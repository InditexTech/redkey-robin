// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/panics"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// RedisClientFactory creates Redis clients for a given address and password.
type RedisClientFactory func(addr, password string) *redis.Client

// HealthReconciler performs health checks and remediation on a Ready cluster.
type HealthReconciler struct {
	checker       *health.Checker
	clientFactory RedisClientFactory
	runtimeConfig *config.RuntimeConfig
	logger        *slog.Logger

	// ephemeral records whether the cluster uses ephemeral (emptyDir) storage. It governs
	// how membership remediation treats a stale node that still owns slots: on ephemeral
	// clusters the recreated pod lost its data and rejoins with a new ID, so the phantom is
	// forgotten and its slots reassigned; on persistent clusters the node keeps its identity
	// and reclaims its slots on rejoin, so it is left untouched to avoid stranding data. It
	// is set per-reconcile via SetEphemeral before Reconcile runs; the zero value (false =
	// persistent) is the conservative default that never reassigns slots out from under a
	// node that could still hold their data.
	ephemeral bool

	// relinker decides when a replica whose link is down is pointed at its primary again.
	relinker replicaRelinker

	// lastReport caches the health report evaluated by the most recent Reconcile call so the
	// caller can surface health conditions/substatus without re-running the check. The reconcile
	// loop drives a single HealthReconciler sequentially, so it needs no synchronization.
	lastReport *health.Report

	// ordinals remembers the ordinal of the pod each node ID was last seen on, so that the slots of a
	// lost primary go to the pod that replaces it (see recoverOrphanSlots). It is lost when Robin
	// restarts, and the slots then go to the lowest empty ordinal.
	ordinalsMu sync.Mutex
	ordinals   map[string]int

	// deferrals are the dead primaries that are kept while a replica that may hold their data does not answer.
	deferrals takeoverDeferrals

	// placements returns where the Redis pods run, so that a replica is pointed at a primary on another node when
	// it can be. Nil places them without regard to their nodes.
	placements func(context.Context) placements
}

func (hr *HealthReconciler) podPlacements(ctx context.Context) placements {
	if hr.placements == nil {
		return nil
	}
	return hr.placements(ctx)
}

// NewHealthReconciler creates a new HealthReconciler.
func NewHealthReconciler(
	checker *health.Checker,
	clientFactory RedisClientFactory,
	runtimeConfig *config.RuntimeConfig,
	logger *slog.Logger,
) *HealthReconciler {
	if logger == nil {
		logger = slog.Default()
	}
	return &HealthReconciler{
		checker:       checker,
		clientFactory: clientFactory,
		runtimeConfig: runtimeConfig,
		logger:        logger.With("component", "health-reconciler"),
	}
}

// Close releases resources held by the health reconciler, closing all cached
// health-check Redis clients. It should be called on shutdown.
func (hr *HealthReconciler) Close() {
	if hr.checker != nil {
		hr.checker.CloseAll()
	}
}

// SetEphemeral records whether the cluster uses ephemeral storage, controlling how
// membership remediation reclaims a stale slot-owning node (see the ephemeral field and
// HealMembership). It must be called before Reconcile so remediation uses the correct
// storage semantics.
func (hr *HealthReconciler) SetEphemeral(ephemeral bool) {
	hr.ephemeral = ephemeral
}

// Reconcile performs health checks and, if needed, remediation on the cluster.
// Returns the recommended schedule for the next reconciliation. Membership remediation
// uses the ephemeral setting recorded via SetEphemeral (see HealMembership).
//
// The health report it evaluated is stored and exposed via LastReport so the caller can surface the
// health state (conditions/substatus) without re-running the check. The reconcile loop drives a
// single HealthReconciler sequentially, so this cached report is safe to read right after the call.
func (hr *HealthReconciler) Reconcile(ctx context.Context, nodes []health.Node, password string, desiredPrimaries, desiredReplicasPerPrimary int) (reconcileSchedule, error) {
	hr.lastReport = nil

	if len(nodes) == 0 {
		return reconcileAfterInterval, fmt.Errorf("no nodes provided for health reconciliation")
	}

	hr.logger.Info("Starting cluster health check", "nodes", len(nodes))

	report, err := hr.checker.Check(ctx, nodes, password, desiredPrimaries, desiredReplicasPerPrimary)
	if err != nil {
		hr.logger.Warn("Health check completed with errors", "error", err)
	}
	if report == nil {
		return reconcileAfterInterval, fmt.Errorf("health check returned nil report: %w", err)
	}
	hr.lastReport = report

	hr.logReport(report)

	if report.Healthy {
		hr.logger.Info("Cluster is healthy")
		return reconcileAfterInterval, nil
	}

	// Sequential remediation pipeline
	hr.logger.Info("Cluster health issues detected, starting remediation")

	if !report.MembershipOK {
		if remErr := hr.remediateMembership(ctx, report, nodes, password); remErr != nil {
			logRetried(ctx, hr.logger, "Membership remediation failed", remErr)
			return reconcileAfterWaitInterval, retried(remErr)
		}
		// Membership changed — the cluster topology is in flux. Further remediation
		// (slots, balance) must use fresh cluster state, not the stale report captured
		// before the MEET. Defer to the next reconciliation cycle.
		hr.logger.Info("Membership remediated, deferring further checks to next cycle")
		return reconcileAfterWaitInterval, nil
	}

	if !report.SlotsCoveredOK {
		if remErr := hr.remediateSlotCoverage(ctx, report, nodes, password); remErr != nil {
			logRetried(ctx, hr.logger, "Slot coverage remediation failed", remErr)
			return reconcileAfterWaitInterval, retried(remErr)
		}
	}

	if !report.ReplicaSpreadOK {
		topologyChanged, remErr := hr.remediateReplicaSpread(ctx, report, nodes, password, desiredPrimaries, desiredReplicasPerPrimary)
		if remErr != nil {
			logRetried(ctx, hr.logger, "Replica spread remediation failed", remErr)
			return reconcileAfterWaitInterval, retried(remErr)
		}
		if topologyChanged {
			// Promoting or demoting nodes reshapes the cluster. The remaining checks
			// (cluster check, balance) must run against fresh state, not the report
			// captured before the change. Defer them to the next reconciliation cycle.
			hr.logger.Info("Replica topology changed, deferring further checks to next cycle")
			return reconcileAfterWaitInterval, nil
		}
	}

	if !report.ReplicaLinksOK {
		hr.remediateReplicaLinks(ctx, report, password)
	}

	if !report.ClusterCheckOK {
		if remErr := hr.remediateClusterCheck(ctx, nodes, password); remErr != nil {
			logRetried(ctx, hr.logger, "Cluster check remediation failed", remErr)
			return reconcileAfterWaitInterval, retried(remErr)
		}
	}

	if !report.BalancedOK {
		if remErr := hr.remediateBalance(ctx, nodes, password); remErr != nil {
			logRetried(ctx, hr.logger, "Balance remediation failed", remErr)
			return reconcileAfterWaitInterval, retried(remErr)
		}
	}

	hr.logger.Info("Remediation complete, will re-check soon")
	return reconcileAfterWaitInterval, nil
}

// LastReport returns the health report evaluated by the most recent Reconcile call, or nil if the
// last call could not produce one (e.g. no nodes). Intended to be read immediately after Reconcile.
func (hr *HealthReconciler) LastReport() *health.Report {
	return hr.lastReport
}

// Check runs the health check WITHOUT remediation and returns the report (also cached for
// LastReport). It lets operation-completion paths populate the health conditions the moment a
// cluster becomes Ready, instead of leaving them Unknown until the next periodic Reconcile.
func (hr *HealthReconciler) Check(ctx context.Context, nodes []health.Node, password string, desiredPrimaries, desiredReplicasPerPrimary int) *health.Report {
	hr.lastReport = nil
	if len(nodes) == 0 {
		return nil
	}
	report, err := hr.checker.Check(ctx, nodes, password, desiredPrimaries, desiredReplicasPerPrimary)
	if err != nil {
		hr.logger.Warn("Post-operation health check completed with errors", "error", err)
	}
	hr.lastReport = report
	return report
}

// logReport logs the health report details.
func (hr *HealthReconciler) logReport(report *health.Report) {
	hr.logger.Info("Health check report",
		"membershipOK", report.MembershipOK,
		"slotsCoveredOK", report.SlotsCoveredOK,
		"replicaSpreadOK", report.ReplicaSpreadOK,
		"replicaLinksOK", report.ReplicaLinksOK,
		"clusterCheckOK", report.ClusterCheckOK,
		"balancedOK", report.BalancedOK,
		"healthy", report.Healthy,
	)
	if len(report.ClusterCheckErrors) > 0 {
		hr.logger.Warn("Cluster check errors", "errors", report.ClusterCheckErrors)
	}
	if len(report.ClusterCheckWarnings) > 0 {
		hr.logger.Warn("Cluster check warnings", "warnings", report.ClusterCheckWarnings)
	}
}

// --- Remediation: Replica links ---

// liveNodeIPs returns the IPs of the nodes of a view that are not failing, without an address or in the handshake, and
// that are therefore worth asking something. The flags are whole: a node that carries `nofailover` is alive.
func liveNodeIPs(view []redis.ClusterNode) map[string]bool {
	live := make(map[string]bool)
	for _, n := range view {
		if !hasAnyFlag(n.Flags, "fail", "fail?", "noaddr", "handshake") {
			live[n.IP] = true
		}
	}
	return live
}

// releaseFailover turns the automatic failover back on in the nodes that ClusterReplicateGuarded pointed at a primary
// and that have synced since, which is the end of the window in which they could win an election with the data of
// another shard (redkey-robin#228). A node that was pointed and then promoted by a coordinated failover (the
// attach of a scale-down hands a shard to a surplus replica and fails it over) is a primary that still carries the
// setting, and Redis publishes it to every node as the `nofailover` flag: it asks the primaries as well
// (redkey-robin#231). It runs on every cycle of a Ready cluster, with replicas or without them (the healing moves a
// replica of a forgotten node in both), not only when something is wrong: the setting is not persistent, but a Robin
// that stopped between pointing the replica and releasing it, or a scale-down that ended before the replica synced,
// leaves it on. It only asks the nodes that the report lists as alive, so a pod that is gone does not hold the cycle
// back.
func (hr *HealthReconciler) releaseFailover(ctx context.Context, nodes []health.Node, password string, report *health.Report) {
	aliveIPs := liveNodeIPs(report.ClusterNodes)
	var wg sync.WaitGroup
	for _, node := range nodes {
		host, _, err := net.SplitHostPort(node.Addr)
		if err != nil || !aliveIPs[host] {
			continue
		}
		wg.Add(1)
		go func(node health.Node) {
			defer wg.Done()
			defer panics.Recover(hr.logger, panics.ReplicaFailoverRelease)
			opCtx, cancel := context.WithTimeout(ctx, membershipPeerOpTimeout)
			defer cancel()
			client := hr.clientFactory(node.Addr, password)
			defer func() { _ = client.Close() }()
			released, err := client.ReleaseFailover(opCtx)
			switch {
			case err != nil:
				hr.logger.Debug("Could not read the failover setting of a node", "node", node.Name, "error", err)
			case released:
				hr.logger.Info("Automatic failover back on in a node that has synced", "node", node.Name)
			}
		}(node)
	}
	wg.Wait()
}

// remediateReplicaLinks points the replicas whose link to their primary is down at that primary again
// with CLUSTER REPLICATE, which makes Redis read the primary's current address. A replica whose
// primary was recreated with the same node ID and another IP keeps replicating from the old address,
// never reconnects, and the cluster still lists it as a replica of the right primary: it holds no
// copy of the shard while everything else looks healthy. See replicaRelinker for when it acts.
func (hr *HealthReconciler) remediateReplicaLinks(ctx context.Context, report *health.Report, password string) {
	for _, issue := range hr.relinker.due(report.UnlinkedReplicas, time.Now()) {
		hr.logger.Info("Re-attaching a replica whose link to its primary is down",
			"replica", issue.Node.Name, "replicaID", issue.ID, "primaryID", issue.MasterID, "staleTarget", issue.Stale)
		client := hr.clientFactory(issue.Node.Addr, password)
		err := client.ClusterReplicate(ctx, issue.MasterID)
		_ = client.Close()
		if err != nil {
			hr.logger.Warn("Failed to re-attach a replica whose link is down, will retry",
				"replica", issue.Node.Name, "error", err)
		}
	}
}

// --- Remediation: Membership ---

// remediateMembership fixes cluster membership by:
// - FOGETting nodes visible in the cluster that don't correspond to real K8s pods
// - MEETing nodes that should be in the cluster but aren't visible
//
// It delegates to HealMembership, the shared membership healer reused by the operation
// reconcilers (scaling and upgrade) so that pod recreation is handled identically in the
// steady state and mid-operation. The slot-owner protection uses the ephemeral setting
// recorded via SetEphemeral.
func (hr *HealthReconciler) remediateMembership(ctx context.Context, _ *health.Report, nodes []health.Node, password string) error {
	hr.logger.Info("Remediating cluster membership")
	_, err := hr.HealMembership(ctx, nodes, password, true, hr.ephemeral)
	return err
}

// membershipPeerOpTimeout bounds each individual CLUSTER FORGET/MEET issued to a peer during
// membership healing. Under pod churn some peers are transiently unreachable; without a per-op
// bound each call would block on the client dial timeout and its retries (~15-25s), and the serial
// fan-out over every peer would stall the whole reconcile loop for minutes. Bounding each op and
// running the fan-out concurrently keeps membership healing to roughly one timeout regardless of how
// many peers are unreachable, so the reconcile loop keeps making progress and re-evaluates against a
// fresh topology on the next cycle.
const membershipPeerOpTimeout = 3 * time.Second

// errViewNotRead is the error of a node whose view was not read because its read panicked.
var errViewNotRead = errors.New("the cluster view of the node was not read")

// forgetFromAllPeers issues CLUSTER FORGET <targetID> to every peer concurrently, each bounded by
// membershipPeerOpTimeout so an unreachable peer fails fast instead of stalling the reconcile loop.
// It returns the addresses of the peers that refused because they replicate the target: a node cannot
// forget its own master.
func (hr *HealthReconciler) forgetFromAllPeers(ctx context.Context, nodes []health.Node, password, targetID string) (followers []string) {
	var (
		wg sync.WaitGroup
		mu sync.Mutex
	)
	for _, node := range nodes {
		wg.Add(1)
		go func(addr string) {
			defer wg.Done()
			defer panics.Recover(hr.logger, panics.MembershipForget)
			opCtx, cancel := context.WithTimeout(ctx, membershipPeerOpTimeout)
			defer cancel()
			client := hr.clientFactory(addr, password)
			defer func() { _ = client.Close() }()
			switch forgetErr := client.ClusterForget(opCtx, targetID); {
			case forgetErr == nil, redis.IsUnknownNode(forgetErr):
				// Done, or the peer had already forgotten it.
			case redis.IsForgetMyMaster(forgetErr):
				// Not a failure: the replica is moved to a live primary below, which is logged.
				mu.Lock()
				followers = append(followers, addr)
				mu.Unlock()
			default:
				hr.logger.Warn("Failed to forget node from peer", "peer", addr, "targetID", targetID, "error", forgetErr)
			}
		}(node.Addr)
	}
	wg.Wait()
	return followers
}

// forgetEverywhere forgets targetID from every peer. A replica of the target refuses, and as long as
// it follows the target the cluster view never converges, so it is first pointed at a live primary
// and then forgets it. Only a stale entry reaches here: its replica can no longer take over (when it
// can, it has been promoted already), so what it holds is not a copy of anything that is still served.
func (hr *HealthReconciler) forgetEverywhere(ctx context.Context, nodes []health.Node, password string, topology []redis.ClusterNode, targetID string) {
	followers := hr.forgetFromAllPeers(ctx, nodes, password, targetID)
	if len(followers) == 0 {
		return
	}
	assigned := make(map[string]int)
	for _, addr := range followers {
		primaryID := pickPrimaryForReplica(topology, targetID, assigned)
		if primaryID == "" {
			hr.logger.Warn("No live primary to move a replica of a forgotten node to", "replica", addr, "targetID", targetID)
			continue
		}
		hr.logger.Info("Moving a replica of a forgotten node to a live primary",
			"replica", addr, "from", targetID, "to", primaryID)
		hr.moveReplicaAndForget(ctx, addr, password, primaryID, targetID)
		assigned[primaryID]++
	}
}

// moveReplicaAndForget makes the node at addr replicate primaryID and forget targetID, its previous
// primary.
func (hr *HealthReconciler) moveReplicaAndForget(ctx context.Context, addr, password, primaryID, targetID string) {
	opCtx, cancel := context.WithTimeout(ctx, membershipPeerOpTimeout)
	defer cancel()
	client := hr.clientFactory(addr, password)
	defer func() { _ = client.Close() }()
	if err := client.ClusterReplicateGuarded(opCtx, primaryID); err != nil {
		hr.logger.Warn("Failed to move a replica to a live primary", "replica", addr, "primaryID", primaryID, "error", err)
		return
	}
	if err := client.ClusterForget(opCtx, targetID); err != nil && !redis.IsUnknownNode(err) {
		hr.logger.Warn("Failed to forget node from a moved replica", "replica", addr, "targetID", targetID, "error", err)
	}
}

// hasFailFlag reports whether a node is flagged fail or fail? (suspected). The flags are compared whole: `nofailover`,
// which a node carries while it is kept from taking a shard over (ClusterReplicateGuarded), contains "fail" and is not
// a failure (redkey-robin#233).
func hasFailFlag(flags string) bool {
	return hasAnyFlag(flags, "fail", "fail?")
}

// pickPrimaryForReplica chooses the live primary a replica of the forgotten node goes to: the one that
// serves slots and has the fewest replicas, counting those already moved in assigned. It returns ""
// when there is none.
func pickPrimaryForReplica(topology []redis.ClusterNode, forgottenID string, assigned map[string]int) string {
	replicas := make(map[string]int)
	for _, cn := range topology {
		if strings.Contains(cn.Flags, "slave") && !hasFailFlag(cn.Flags) {
			replicas[cn.Primary]++
		}
	}
	best, bestScore := "", 0
	for _, cn := range topology {
		if cn.ID == forgottenID || !strings.Contains(cn.Flags, "master") || hasFailFlag(cn.Flags) ||
			strings.Contains(cn.Flags, "noaddr") || strings.Contains(cn.Flags, "handshake") {
			continue
		}
		score := replicas[cn.ID] + assigned[cn.ID]
		if !redis.OwnsSlots(cn.Slots) {
			score += len(topology) // a primary with no slots is the last resort
		}
		if best == "" || score < bestScore || (score == bestScore && cn.ID < best) {
			best, bestScore = cn.ID, score
		}
	}
	return best
}

// seedClusterIPs returns the IPs of the nodes that the seed lists, which are the members of the cluster for the meet
// below.
func seedClusterIPs(seedAddr string, seedView []redis.ClusterNode) map[string]struct{} {
	// The node we queried reports itself in CLUSTER NODES with an empty IP (the
	// "myself" entry shows ":6379@16379"). If we indexed that empty string, the seed —
	// which is always a live cluster member — would not be recognized as in-cluster.
	// When the cluster has collapsed to a single surviving master (e.g. after a chaos
	// event wiped every other node), that seed is the ONLY member able to issue MEET,
	// so failing to recognize it leaves the meet loop unable to readmit any node and
	// the healing spins forever. Resolve the empty self-IP to the seed's real IP.
	seedIP := extractIP(seedAddr)
	clusterIPs := make(map[string]struct{}, len(seedView))
	for _, cn := range seedView {
		ip := cn.IP
		if ip == "" {
			ip = seedIP
		}
		clusterIPs[ip] = struct{}{}
	}
	return clusterIPs
}

// meetMissingNodes meets the live pods that are missing from the cluster (the ones the seed does not list
// and the ones some other node does not list, see podsUnknownToSomeNode, or that list no other node, see
// isolatedMembers), from every in-cluster peer. It reports whether it met any. seedView is what the seed listed
// and views the view of every node.
func (hr *HealthReconciler) meetMissingNodes(
	ctx context.Context, nodes []health.Node, seedAddr string, seedView []redis.ClusterNode,
	views [][]redis.ClusterNode, password string,
) bool {
	clusterIPs := seedClusterIPs(seedAddr, seedView)

	met := false
	unknown := podsUnknownToSomeNode(nodes, views, clusterIPs)
	for ip := range isolatedMembers(nodes, views, clusterIPs) {
		unknown[ip] = struct{}{}
	}
	for i, node := range nodes {
		ip := extractIP(node.Addr)
		if i < len(views) && views[i] == nil {
			// A node that did not answer cannot take part in a handshake: a Redis whose event loop is blocked
			// accepts the connection and never answers. Meeting it only reported a change in every cycle, which
			// ended the cycle before the operation in progress could run (redkey-robin#146). It is met in the
			// first cycle in which it answers.
			hr.logger.Debug("Not meeting a node that does not answer", "addr", node.Addr)
			continue
		}
		_, inCluster := clusterIPs[ip]
		if _, unknownToPeers := unknown[ip]; inCluster && !unknownToPeers {
			continue
		}
		hr.logger.Info("Meeting missing node from all cluster members",
			"addr", node.Addr, "ip", ip, "inSeedView", inCluster)
		// Issue CLUSTER MEET from all existing cluster nodes, not just the seed.
		// After CLUSTER FORGET, each node maintains a 60-second blacklist for the
		// forgotten node's ID. CLUSTER MEET is silently dropped if the revealed ID
		// is blacklisted. By meeting from all nodes we ensure the node is re-added
		// as soon as any node's blacklist entry expires.
		hr.meetFromAllPeers(ctx, nodes, clusterIPs, password, ip)
		met = true
	}
	return met
}

// liveNodeAddresses maps the ID of every node that answered to the address it was reached at: the
// `myself` entry of each view (Client.GetClusterNodes puts the address the client dialled in it). Nodes
// that could not be queried are not in it.
func liveNodeAddresses(views [][]redis.ClusterNode) map[string]string {
	live := map[string]string{}
	for _, view := range views {
		for _, cn := range view {
			if strings.Contains(cn.Flags, "myself") && cn.ID != "" && cn.IP != "" {
				live[cn.ID] = cn.IP
			}
		}
	}
	return live
}

// podsUnknownToSomeNode returns the IPs of the live pods that are in the seed's view (clusterIPs) but that
// some other node of the cluster does not list. views[i] is the view of nodes[i], nil when it could not be
// read. The seed's view alone cannot tell: a node the others forgot (a persistent pod that came back with
// another IP, forgotten as stale) is always in its own view, so if it is the seed nobody would meet it
// again, and the other nodes ignore what an unknown node sends them. A node that lists no other node is
// not a reader: it is not part of the cluster yet and healing meets it from the seed's view, or it is cut off
// and isolatedMembers finds it.
func podsUnknownToSomeNode(nodes []health.Node, views [][]redis.ClusterNode, clusterIPs map[string]struct{}) map[string]struct{} {
	unknown := map[string]struct{}{}
	for i, reader := range nodes {
		readerIP := extractIP(reader.Addr)
		if _, member := clusterIPs[readerIP]; !member || i >= len(views) {
			continue
		}
		known := map[string]struct{}{readerIP: {}}
		others := 0
		for _, cn := range views[i] {
			if cn.IP != "" {
				known[cn.IP] = struct{}{}
			}
			if !strings.Contains(cn.Flags, "myself") {
				others++
			}
		}
		if others == 0 {
			continue
		}
		for _, other := range nodes {
			ip := extractIP(other.Addr)
			if _, member := clusterIPs[ip]; !member {
				continue
			}
			if _, listed := known[ip]; !listed {
				unknown[ip] = struct{}{}
			}
		}
	}
	return unknown
}

// isolatedMembers returns the IPs of the live pods that the seed lists but that list no other node (redkey-robin#203).
// A node that was reset knows only itself, and the rest of the cluster keeps listing it, so no view says that it is cut
// off: a replica that Robin promotes to an empty primary is reset and then met, and if Robin stops between the two
// nothing meets it again. A node that does not answer is not one of them, and there is nobody to meet the node from
// when the seed lists nothing else (the other pods are not in its view, which is for the meet of the missing nodes).
func isolatedMembers(nodes []health.Node, views [][]redis.ClusterNode, clusterIPs map[string]struct{}) map[string]struct{} {
	isolated := map[string]struct{}{}
	if len(clusterIPs) < 2 {
		return isolated
	}
	for i, node := range nodes {
		ip := extractIP(node.Addr)
		if _, member := clusterIPs[ip]; !member || i >= len(views) || len(views[i]) == 0 {
			continue
		}
		listsOthers := slices.ContainsFunc(views[i], func(cn redis.ClusterNode) bool {
			return !strings.Contains(cn.Flags, "myself")
		})
		if !listsOthers {
			isolated[ip] = struct{}{}
		}
	}
	return isolated
}

// meetIsolatedMembers meets, from every other member, the nodes that the seed lists and that list no other node.
// It is for the flows that must not meet a node that is not in the cluster yet (see HealMembership): a node that the
// seed lists is already part of the topology that they work from. It reports whether it met any.
func (hr *HealthReconciler) meetIsolatedMembers(
	ctx context.Context, nodes []health.Node, seedAddr string, seedView []redis.ClusterNode,
	views [][]redis.ClusterNode, password string,
) bool {
	clusterIPs := seedClusterIPs(seedAddr, seedView)
	isolated := isolatedMembers(nodes, views, clusterIPs)
	met := false
	for _, node := range nodes {
		ip := extractIP(node.Addr)
		if _, ok := isolated[ip]; !ok {
			continue
		}
		hr.logger.Info("Meeting a node that lists no other node from all cluster members", "addr", node.Addr, "ip", ip)
		hr.meetFromAllPeers(ctx, nodes, clusterIPs, password, ip)
		met = true
	}
	return met
}

// meetFromAllPeers issues CLUSTER MEET <targetIP> to every in-cluster peer concurrently, each bounded
// by membershipPeerOpTimeout. Peers not yet in the cluster view are skipped, and so is the target.
func (hr *HealthReconciler) meetFromAllPeers(ctx context.Context, nodes []health.Node, clusterIPs map[string]struct{}, password, targetIP string) {
	var wg sync.WaitGroup
	for _, peer := range nodes {
		peerIP := extractIP(peer.Addr)
		if _, peerInCluster := clusterIPs[peerIP]; !peerInCluster || peerIP == targetIP {
			continue // skip nodes not yet in the cluster, and the node that is being met
		}
		wg.Add(1)
		go func(addr string) {
			defer wg.Done()
			defer panics.Recover(hr.logger, panics.MembershipMeet)
			opCtx, cancel := context.WithTimeout(ctx, membershipPeerOpTimeout)
			defer cancel()
			client := hr.clientFactory(addr, password)
			defer func() { _ = client.Close() }()
			if meetErr := client.ClusterMeet(opCtx, targetIP, redis.DefaultPort); meetErr != nil {
				hr.logger.Warn("Failed to meet from peer", "peer", addr, "target", targetIP, "error", meetErr)
			}
		}(peer.Addr)
	}
	wg.Wait()
}

// promoteReplicaOfDeadMaster force-promotes the most up-to-date replica of the given (dead) master
// to a primary via CLUSTER FAILOVER TAKEOVER, so the master's slots stay served by the replica's data
// copy and the dead master — no longer anyone's master — can then be forgotten without a replica
// refusing with "Can't forget my master". It is the failover Robin performs when Redis' own
// auto-failover is stuck (e.g. the replica exceeded cluster-replica-validity-factor after a long
// disconnect). Only replicas that completed their full synchronization are candidates, and the one
// with the highest replication offset wins, as in Redis' own election: a replica attached moments
// ago (for instance a pod receiving a shard during a Rolling N+1 upgrade) holds no data yet, and
// TAKEOVER ignores the validity checks that keep Redis from electing it. A replica that holds the data of
// another shard is not a candidate either: it can be a replica that was pointed at the dead primary a
// moment ago and has not copied anything from it, and its offset, from another stream, is not
// comparable with the others (redkey-robin#211). That includes the data of a drained primary that has no slots
// left but is still a primary (redkey-robin#235). Only one replica is promoted; any others re-replicate the
// new primary via gossip.
//
// The outcome tells a shard that no replica holds from one whose replica did not say (it does not answer in time, it is
// flagged as failing and answers, or its takeover failed): that replica may hold the only copy, and the caller must not
// give the primary up for lost because of it (redkey-robin#237). A replica flagged as failing is asked for that reason
// only, never promoted: a node that its peers do not reach could not tell them that it took the slots.
func (hr *HealthReconciler) promoteReplicaOfDeadMaster(ctx context.Context, clusterNodes []redis.ClusterNode, expectedIPs map[string]struct{}, password, masterID string) takeoverOutcome {
	var candidates []redis.ClusterNode
	for _, rn := range clusterNodes {
		if rn.Primary != masterID || rn.IP == "" {
			continue
		}
		if !strings.Contains(rn.Flags, "slave") {
			continue
		}
		if _, live := expectedIPs[rn.IP]; !live {
			continue // only promote a replica backed by a live pod
		}
		candidates = append(candidates, rn)
	}
	if len(candidates) == 0 {
		return takeoverNone
	}
	otherShards := hr.otherShardsReplicationIDs(ctx, clusterNodes, expectedIPs, password, masterID)

	var best redis.ClusterNode
	bestOffset := int64(-1)
	unverified := false
	for _, rn := range candidates {
		state, err := hr.replicaStateOf(ctx, rn, password)
		if err != nil && !processGone(err) {
			hr.logger.Info("Not promoting a replica of a dead master that does not say what it holds",
				"replicaID", rn.ID, "replicaIP", rn.IP, "masterID", masterID, "error", err)
			unverified = true
			continue
		}
		if err != nil || !state.Synced {
			hr.logger.Info("Not promoting a replica of a dead master that holds no complete copy",
				"replicaID", rn.ID, "replicaIP", rn.IP, "masterID", masterID, "error", err)
			continue
		}
		if id, shared := sharedReplicationID(state.ReplIDs, otherShards); shared {
			hr.logger.Info("Not promoting a replica of a dead master that holds the data of another shard",
				"replicaID", rn.ID, "replicaIP", rn.IP, "masterID", masterID, "replicationID", id)
			continue
		}
		if isConfirmedFail(rn.Flags) {
			hr.logger.Info("Not promoting a replica of a dead master that is flagged as failing",
				"replicaID", rn.ID, "replicaIP", rn.IP, "masterID", masterID)
			unverified = true
			continue
		}
		if state.Offset > bestOffset {
			best, bestOffset = rn, state.Offset
		}
	}
	if bestOffset < 0 {
		if unverified {
			return takeoverUnverified
		}
		return takeoverNone
	}
	client := hr.clientFactory(clientAddress(best), password)
	err := client.ClusterFailoverTakeover(ctx)
	_ = client.Close()
	if err != nil {
		hr.logger.Warn("Failed to promote replica of dead master via takeover",
			"replicaID", best.ID, "replicaIP", best.IP, "masterID", masterID, "error", err)
		return takeoverUnverified
	}
	hr.logger.Info("Promoted replica of dead master to primary via failover takeover",
		"replicaID", best.ID, "replicaIP", best.IP, "masterID", masterID, "offset", bestOffset)
	return takeoverPromoted
}

// otherShardsReplicationIDs returns the replication IDs that the live primaries of the other shards hold: the
// primaries that are not failing and are not the dead one. A replica that holds one of them has the data of that
// shard. A primary that owns no slots is one too, if it is a drained primary that has not been removed yet: its
// slots, and its keys, were migrated away, but a replica that follows it still holds them, and a replica of a
// kept shard that a scale-down pointed at the dead primary holds them until its synchronization has loaded, with an
// offset from a stream that is not comparable with the others (redkey-robin#235). From such a primary only the
// current ID counts: a node that was reset or recycled keeps the ID of the shard it left as the previous one, and
// the real replicas of that shard would be kept from taking it over. It reads the primaries in parallel and skips
// the ones it cannot read, so it can only miss a shard, never block the takeover.
func (hr *HealthReconciler) otherShardsReplicationIDs(
	ctx context.Context, clusterNodes []redis.ClusterNode, expectedIPs map[string]struct{}, password, deadMasterID string,
) map[string]struct{} {
	var holders []redis.ClusterNode
	for _, cn := range clusterNodes {
		if cn.ID == deadMasterID || cn.IP == "" || !strings.Contains(cn.Flags, "master") || isConfirmedFail(cn.Flags) {
			continue
		}
		if _, live := expectedIPs[cn.IP]; live {
			holders = append(holders, cn)
		}
	}
	ids := make([][]string, len(holders))
	var wg sync.WaitGroup
	for i := range holders {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer panics.Recover(hr.logger, panics.MembershipViews)
			queryCtx, cancel := context.WithTimeout(ctx, membershipPeerOpTimeout)
			defer cancel()
			client := hr.clientFactory(clientAddress(holders[i]), password)
			defer func() { _ = client.Close() }()
			got, err := client.ReplicationIDs(queryCtx)
			if err != nil {
				hr.logger.Debug("Cannot read the replication IDs of a primary", "node", holders[i].ID, "error", err)
				return
			}
			if !redis.OwnsSlots(holders[i].Slots) && len(got) > 1 {
				got = got[:1] // ReplicationIDs lists the current ID first
			}
			ids[i] = got
		}(i)
	}
	wg.Wait()
	all := make(map[string]struct{})
	for _, got := range ids {
		for _, id := range got {
			all[id] = struct{}{}
		}
	}
	return all
}

// sharedReplicationID returns the first of ids that is also in others.
func sharedReplicationID(ids []string, others map[string]struct{}) (string, bool) {
	for _, id := range ids {
		if _, ok := others[id]; ok {
			return id, true
		}
	}
	return "", false
}

// PromoteReplicasOfDeadPrimaries promotes, with CLUSTER FAILOVER TAKEOVER, the synced replica of every primary that
// owns slots and that the cluster flags `fail`, when its pod is gone (its IP is not among the live pods) or the node at
// its address answers with another ID. It is the part of HealMembership that cannot wait: Redis does not let a replica
// start another election until twice the failover timeout after its last one (2 × 2 × cluster-node-timeout), so when a
// shard loses its primary twice in a short while (during a rolling upgrade under faults), its replica only takes over
// when something promotes it (redkey-robin#164). Nothing is forgotten or met here, and a failing node that still
// answers with its own ID (a partition) is left to Redis. It returns whether a replica was promoted.
func (hr *HealthReconciler) PromoteReplicasOfDeadPrimaries(
	ctx context.Context, nodes []health.Node, password string,
) (bool, error) {
	if len(nodes) == 0 {
		return false, nil
	}
	expectedIPs := make(map[string]struct{}, len(nodes))
	for _, node := range nodes {
		expectedIPs[extractIP(node.Addr)] = struct{}{}
	}
	views, viewErrs := hr.readNodeViews(ctx, nodes, password)
	first := slices.IndexFunc(viewErrs, func(err error) bool { return err == nil })
	if first < 0 {
		return false, fmt.Errorf("getting cluster nodes from any of the %d nodes, the first from %s: %w",
			len(nodes), nodes[0].Addr, viewErrs[0])
	}
	live := answering(nodes, views)
	views = moveToFront(views, first)
	topology, entries := mergeViews(views[0], append([][]redis.ClusterNode{nil}, views[1:]...), expectedIPs)
	liveAt := liveNodeAddresses(views)
	promoted := false
	for _, cn := range entries {
		if cn.IP == "" || !strings.Contains(cn.Flags, "master") || !isConfirmedFail(cn.Flags) ||
			!redis.OwnsSlots(cn.Slots) {
			continue
		}
		if _, alive := liveAt[cn.ID]; alive {
			continue
		}
		if _, expected := expectedIPs[cn.IP]; expected && hr.answersAsEntry(ctx, cn, password) {
			continue
		}
		if hr.takeShardOver(ctx, live, cn, topology, expectedIPs, password) == takeoverPromoted {
			promoted = true
		}
	}
	return promoted, nil
}

// answersAsEntry reports whether the node at the address of a cluster entry answers with the ID of the
// entry, that is, whether that node is alive and is the one the entry stands for. A recreated pod answers
// with another ID or does not answer at all.
func (hr *HealthReconciler) answersAsEntry(ctx context.Context, cn redis.ClusterNode, password string) bool {
	same, _ := hr.askEntry(ctx, cn, password)
	return same
}

// isForgettableNoaddrGhost reports whether a cluster node is a Redis `noaddr` phantom that can be
// forgotten safely: it has no address (":0@0"), carries the `noaddr` flag, and owns no slots. Such
// an entry is left behind when a pod is deleted and recreated (e.g. during a rolling upgrade) and
// the cluster loses its address; it is unreachable, holds no data, and otherwise keeps membership
// unhealthy until it is removed. A node still mid-handshake has a real address and is therefore not
// matched, and a slot-owning entry is excluded so its data is never stranded by a premature forget.
func isForgettableNoaddrGhost(cn redis.ClusterNode) bool {
	return cn.IP == "" &&
		strings.Contains(cn.Flags, "noaddr") &&
		!redis.OwnsSlots(cn.Slots)
}

// isNoaddrSlotOwner reports whether a cluster node is a Redis `noaddr` entry that still owns slots.
// A node that was restarted at the same address under a new ID leaves its previous ID like this: the
// peers clear the address of the entry when the node at the old address answers with another ID, and
// an entry without an address is never pinged, so it is never marked as failing and its replica is
// never promoted.
func isNoaddrSlotOwner(cn redis.ClusterNode) bool {
	return cn.IP == "" &&
		strings.Contains(cn.Flags, "noaddr") &&
		redis.OwnsSlots(cn.Slots)
}

// readNodeViews reads CLUSTER NODES from every node at once, each bounded by membershipPeerOpTimeout, and
// returns the view of each node and the error of the ones that could not be queried (nil for the ones that
// answered), both indexed like nodes. The views are what tells which entries to forget and whether a node is
// known to all the others; a node that does not answer, such as a pod that was lost after the list of pods
// was read, costs one timeout and does not hold up the rest.
func (hr *HealthReconciler) readNodeViews(
	ctx context.Context, nodes []health.Node, password string,
) (views [][]redis.ClusterNode, errs []error) {
	views = make([][]redis.ClusterNode, len(nodes))
	errs = make([]error, len(nodes))
	for i := range errs {
		errs[i] = errViewNotRead // what stays if the read of a node panics
	}
	var wg sync.WaitGroup
	for i := range nodes {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer panics.Recover(hr.logger, panics.MembershipViews)
			queryCtx, cancel := context.WithTimeout(ctx, membershipPeerOpTimeout)
			defer cancel()
			client := hr.clientFactory(nodes[i].Addr, password)
			defer func() { _ = client.Close() }()
			views[i], errs[i] = client.GetClusterNodes(queryCtx)
			if errs[i] != nil {
				views[i] = nil
				hr.logger.Debug("Cannot read the cluster view of a node for membership healing",
					"node", nodes[i].Name, "error", errs[i])
			}
		}(i)
	}
	wg.Wait()
	return views, errs
}

// moveToFront returns a copy of s with the element at index i first and the others in their order.
func moveToFront[T any](s []T, i int) []T {
	out := make([]T, 0, len(s))
	out = append(out, s[i])
	out = append(out, s[:i]...)
	return append(out, s[i+1:]...)
}

// mergeViews merges the views of the other nodes into the seed's. It returns the whole topology (every
// distinct node any of them lists, with the slots and the primary the seed lacks for the nodes it does know),
// which is where the replicas of a primary are looked up, and the entries to consider for forgetting: the
// seed's, plus those other nodes list for nodes that no live pod serves (no address, or an IP that is not a
// live pod). What the others list for a live pod, including that it is failing, is left out: only the seed's
// judgement of a live node counts for forgetting it. views[0], the seed's, is not read here.
func mergeViews(
	seedView []redis.ClusterNode, views [][]redis.ClusterNode, expectedIPs map[string]struct{},
) (topology, candidates []redis.ClusterNode) {
	topology = slices.Clone(seedView)
	index := make(map[string]int, len(topology))
	for i, cn := range topology {
		index[cn.ID] = i
	}
	seeded := len(topology)
	for _, view := range views {
		for _, cn := range view {
			if strings.Contains(cn.Flags, "myself") || strings.Contains(cn.Flags, "handshake") {
				continue
			}
			if i, known := index[cn.ID]; known {
				if topology[i].Slots == "" && cn.Slots != "" {
					// The epoch goes with the slots: for a node that the seed lists as a replica it is the one of its
					// primary, and the view that gives it slots can be older than that.
					topology[i].Slots, topology[i].Epoch = cn.Slots, cn.Epoch
				}
				if (topology[i].Primary == "" || topology[i].Primary == "-") && cn.Primary != "" && cn.Primary != "-" {
					topology[i].Primary = cn.Primary
				}
				continue
			}
			index[cn.ID] = len(topology)
			topology = append(topology, cn)
		}
	}

	// What a node says about itself fills in the primary that it follows: the others show it as `slave -` once they
	// have forgotten that primary, and no replica would be found to take its shard over (redkey-robin#246).
	for _, view := range views {
		for _, cn := range view {
			i, known := index[cn.ID]
			if known && strings.Contains(cn.Flags, "myself") && strings.Contains(topology[i].Flags, "slave") &&
				(topology[i].Primary == "" || topology[i].Primary == "-") {
				topology[i].Primary = cn.Primary
			}
		}
	}

	candidates = slices.Clone(topology[:seeded])
	for _, cn := range topology[seeded:] {
		if _, live := expectedIPs[cn.IP]; cn.IP == "" || !live {
			candidates = append(candidates, cn)
		}
	}
	return topology, candidates
}

// HealMembership reconciles cluster membership against the set of live pods provided in
// nodes, which is the source of truth. When Kubernetes recreates a pod (e.g. it is moved
// to another node during scaling or upgrade), the pod comes back with a new IP — and, for
// ephemeral clusters, a new node ID — while its former entry lingers in the gossip table,
// often still owning slots. HealMembership:
//   - FORGETs every cluster node whose IP is not among the live pod IPs (the lingering
//     trace of a deleted or recreated pod), issuing the FORGET from every live node;
//   - when meetMissing is true, MEETs every live pod not yet in the cluster view (a
//     recreated member that must be reintegrated), issuing MEET from all in-cluster peers
//     so a post-FORGET blacklist on any single node cannot silently drop it;
//   - runs redis-cli --cluster fix once if a slot-owning node was forgotten, to re-cover
//     the slots orphaned by the removal.
//
// The ephemeral flag governs how a stale node that STILL OWNS SLOTS is handled — the one
// case where forgetting is destructive:
//   - ephemeral=true: the recreated pod loses its data (emptyDir) and rejoins with a brand
//     new node ID, so the old slot-owning entry is a true phantom that will never reclaim
//     its slots. It is forgotten and its slots are re-covered with cluster fix.
//   - ephemeral=false (persistent): the recreated pod keeps its PVC, hence its nodes.conf
//     and node ID, and will reclaim those slots on rejoin (or a replica has already failed
//     over). Forgetting and reassigning now would strand its data, so slot-owning stale
//     entries are left untouched and simply waited out. Only slotless stale entries (which
//     hold no data) are forgotten. This mirrors forgetFailedNodes' slot-owner protection.
//
// It returns changed=true if any node was forgotten or met, so callers can requeue and
// re-evaluate from a clean topology; when nothing changed it is a fast no-op.
//
// meetMissing MUST be false for the scale-up flow: that flow rebalances slots across all
// empty masters, so meeting a not-yet-classified empty node here could hand slots to a pod
// destined to become a replica. Scale-up meets its own new nodes with explicit roles. A
// node that the seed already lists and that lists no other node is not new, it is cut off,
// and it is met in every flow (see isolatedMembers).
func (hr *HealthReconciler) HealMembership(ctx context.Context, nodes []health.Node, password string, meetMissing, ephemeral bool) (bool, error) {
	if len(nodes) == 0 {
		return false, fmt.Errorf("no nodes provided for membership healing")
	}
	// Build the set of expected IPs from the live pod list.
	expectedIPs := make(map[string]struct{}, len(nodes))
	for _, node := range nodes {
		expectedIPs[extractIP(node.Addr)] = struct{}{}
	}

	// Use the first node that answers as the command executor. The pods are listed once, at the start of the
	// cycle, so one of them may have been lost since (it is the one that is not there to answer): reading the
	// seed from nodes[0] blocked the cycle for the dial timeouts of a dead address (~25 s) and ended it with an
	// error, with the rest of the cluster waiting. Every node is asked at once, each bounded by
	// membershipPeerOpTimeout, so a dead address costs one timeout wherever it is, and the views that are
	// needed anyway to look for the entries to forget are read in the same pass.
	views, viewErrs := hr.readNodeViews(ctx, nodes, password)
	first := slices.IndexFunc(viewErrs, func(err error) bool { return err == nil })
	if first < 0 {
		return false, fmt.Errorf("getting cluster nodes from any of the %d nodes, the first from %s: %w",
			len(nodes), nodes[0].Addr, viewErrs[0])
	}
	if first > 0 {
		hr.logger.Warn("A node does not answer, healing the membership from another one",
			"unreachable", nodes[0].Name, "seed", nodes[first].Name)
		nodes, views = moveToFront(nodes, first), moveToFront(views, first)
	}
	seedAddr := nodes[0].Addr
	seedClient := hr.clientFactory(seedAddr, password)
	defer func() { _ = seedClient.Close() }()
	clusterNodes := views[0]

	// The seed's view is what the meet below works from, but it is not the only one that can hold
	// an entry to heal: a node restarted at the same address (an ephemeral pod whose container
	// crashed) is a new node that has never heard of its previous ID, while the others keep it, with
	// no address and with its slots. Read the entries to forget from every node.
	topology, entries := mergeViews(clusterNodes, append([][]redis.ClusterNode{nil}, views[1:]...), expectedIPs)
	if hr.resetSplitRoles(ctx, nodes, views, password) {
		// The reset nodes know no other node now; the next cycle meets them again.
		return true, hr.waitForGossip(ctx)
	}
	liveAt := liveNodeAddresses(views)
	ordinalOfIP := make(map[string]int, len(nodes))
	for _, n := range nodes {
		ordinalOfIP[extractIP(n.Addr)] = podOrdinal(n.Name)
	}
	hr.rememberOrdinals(liveAt, ordinalOfIP)

	// FORGET nodes whose IP does not correspond to a live pod.
	forgot := false
	forgotSlotOwner := false
	// orphans are the slots of the stale slot owners that are forgotten, one entry per node.
	var orphans []orphanSlots
	for _, cn := range entries {
		if ip, alive := liveAt[cn.ID]; alive && ip != cn.IP {
			// The node of this entry answered a moment ago, under another address: a persistent pod
			// restarted with a new IP keeps its ID, and its peers list the old address until they hear
			// from it. It is not a ghost: forgetting it only costs a meet (and the blacklist of 60 s),
			// and promoting its replica takes the slots from a master that is alive and whose
			// acknowledged writes the replica may not have. Meeting it at its address, which is done
			// below, makes the peers update the entry.
			hr.logger.Info("Not forgetting a node that is alive under another address",
				"nodeID", cn.ID, "entryIP", cn.IP, "nodeIP", ip, "nodeFlags", cn.Flags)
			continue
		}
		if cn.IP == "" {
			// A node with no address (":0@0") carries the Redis `noaddr` flag: the cluster kept an
			// entry for a node whose address it lost — typically a pod deleted and recreated during a
			// rolling upgrade, whose new incarnation rejoined under a fresh ID. It is unreachable and
			// cannot be matched to a live pod, so membership stays unhealthy until it is removed, yet
			// it does not always age out of gossip within a reconcile window (observed as a lingering
			// 7th "known node" that fails the post-upgrade node-count check). Forget the phantom so the
			// cluster converges. A node still mid-handshake has a real address (so it is untouched
			// here), and a slot-owning entry is left in place (its data is reclaimed on rejoin / served
			// by a replica) to avoid stranding data — mirroring the slot-owner protection below.
			if isForgettableNoaddrGhost(cn) {
				hr.logger.Info("Forgetting noaddr phantom node from cluster",
					"nodeID", cn.ID, "addr", cn.Addr, "flags", cn.Flags)
				hr.forgetEverywhere(ctx, nodes, password, topology, cn.ID)
				forgot = true
				continue
			}
			if !isNoaddrSlotOwner(cn) {
				hr.logger.Warn("Skipping node with empty IP in membership healing", "nodeID", cn.ID, "addr", cn.Addr)
				continue
			}
			// A noaddr entry that owns slots is a primary that is gone: Redis never marks a node without
			// an address as failing, so its replica is never promoted and nothing else would ever end
			// it. It is handled below like the entry of a primary whose pod no longer exists.
		}
		_, expected := expectedIPs[cn.IP]
		// A master in confirmed fail is a dead pod. On ephemeral clusters the recreated pod
		// rejoins with a brand-new node ID, so a fail entry is a true ghost even while its old
		// IP is still (transiently) reported by Kubernetes. Forgetting it here — instead of only
		// when its IP is no longer a live pod — clears the unreachable masters that otherwise make
		// the subsequent redis-cli --cluster fix abort ("Fixing slots coverage with N unreachable
		// masters is dangerous"), so slot re-coverage can make progress in this cycle rather than
		// being deferred until gossip ages the entry out on its own. Only confirmed fail is treated
		// as a ghost; transient pfail/fail? are left alone. Slot-owner protection below still keeps
		// persistent slot owners in place so they can reclaim their data on rejoin.
		staleGhost := expected && isConfirmedFail(cn.Flags)
		if expected && !staleGhost {
			continue
		}
		if hr.keepStaleNode(ctx, cn, staleGhost, topology, expectedIPs, password, ephemeral) {
			continue
		}
		ownsSlots := redis.OwnsSlots(cn.Slots)
		if ownsSlots {
			// The stale node still owns slots. If it has a reachable replica, force that replica to
			// take over: this preserves the slots (served by the replica's data copy) and, once the
			// dead node is no longer anyone's master, lets the FORGET below succeed instead of being
			// rejected with "Can't forget my master". This is the failover Robin performs when Redis'
			// own auto-failover is stuck (e.g. the replica exceeded cluster-replica-validity-factor).
			outcome := hr.takeShardOver(ctx, answering(nodes, views), cn, topology, expectedIPs, password)
			if outcome == takeoverPromoted || outcome == takeoverAlready {
				hr.logger.Info("The shard of a slot-owning stale node has a new primary; deferring forget to next cycle",
					"nodeID", cn.ID, "nodeIP", cn.IP)
				forgot = true // topology changed — requeue and re-evaluate from the promoted state
				continue
			}
			if hr.keepDeadOwner(cn, outcome, ephemeral) {
				continue
			}
			// Ephemeral with no replica: the recreated pod lost its data, so the slot-owning entry is
			// a true phantom. Fall through to forget it; its slots are re-covered by cluster fix.
			hr.logger.Warn("Giving up the slots of a dead primary: no replica of it can take them over",
				"nodeID", cn.ID, "nodeIP", cn.IP, "slots", cn.Slots)
		}
		hr.logger.Info("Forgetting stale node from cluster",
			"nodeID", cn.ID, "nodeIP", cn.IP, "nodeFlags", cn.Flags, "ownsSlots", ownsSlots, "staleGhost", staleGhost)
		hr.forgetEverywhere(ctx, nodes, password, topology, cn.ID)
		forgot = true
		if ownsSlots {
			forgotSlotOwner = true
			orphans = append(orphans, orphanSlots{id: cn.ID, slots: cn.Slots})
		}
	}

	met := false
	if meetMissing {
		met = hr.meetMissingNodes(ctx, nodes, seedAddr, clusterNodes, views, password)
	} else {
		met = hr.meetIsolatedMembers(ctx, nodes, seedAddr, clusterNodes, views, password)
	}

	// Re-cover slots orphaned by forgetting a slot-owning node (only possible on ephemeral
	// clusters, where the recreated pod lost its data). redis-cli refuses to rebalance or
	// reshard a cluster with uncovered slots, so this repair is what lets the subsequent
	// operation make progress. Forgetting slotless nodes orphans nothing, so no fix runs.
	//
	// The slots of each lost primary go to an empty primary, as they were, before redis-cli looks at them:
	// its fix gives every slot that has no keys to a random primary, so the slots of one shard end up one
	// by one over every node, the pods of a Rolling N+1 step among them (see recoverOrphanSlots).
	if forgotSlotOwner {
		// redis-cli --cluster fix gives every slot that nobody owns in the view it reads to a primary of that
		// view, so it must not read it from a pod recreated empty, which is a cluster of one node until the
		// gossip reaches it: it would take every slot that its view lacks for itself, and win them from the live
		// primaries with the higher configEpoch once met, along with their keys. The slots are covered from the
		// most complete view, which is the seed's unless the seed is such a pod.
		slotSeed := seedClient
		if best := bestViewIndex(views); best > 0 {
			hr.logger.Info("Covering the slots of a lost primary from a more complete view than the seed's",
				"seed", nodes[0].Name, "view", nodes[best].Name)
			slotSeed = hr.clientFactory(nodes[best].Addr, password)
			defer func() { _ = slotSeed.Close() }()
		}
		if err := hr.recoverSlotCoverage(ctx, slotSeed, met, ordinalOfIP, expectedIPs, password, orphans); err != nil {
			return forgot || met, err
		}
	}

	changed := forgot || met
	if changed {
		if err := hr.waitForGossip(ctx); err != nil {
			return changed, err
		}
	}

	hr.logger.Info("Membership healing complete", "forgot", forgot, "forgotSlotOwner", forgotSlotOwner, "met", met)
	return changed, nil
}

// waitForGossip waits for the cluster to converge after a membership change, before the caller re-evaluates it.
func (hr *HealthReconciler) waitForGossip(ctx context.Context) error {
	meetWait := hr.runtimeConfig.ClusterMeetWait()
	hr.logger.Info("Membership changed, waiting for gossip convergence", "duration", meetWait)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(meetWait):
		return nil
	}
}

// recoverSlotCoverage covers again the slots of the stale slot owners that were forgotten: onto empty primaries
// (recoverOrphanSlots) and then with redis-cli --cluster fix, which also closes open slots and is what is left
// to cover the slots that the first step could not. It returns an error only when ctx ends.
func (hr *HealthReconciler) recoverSlotCoverage(
	ctx context.Context, seed *redis.Client, met bool, ordinalOfIP map[string]int, expectedIPs map[string]struct{},
	password string, orphans []orphanSlots,
) error {
	if met {
		// The replacement pods were just met: let the cluster learn about them.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(hr.runtimeConfig.ClusterMeetWait()):
		}
	}
	hr.recoverOrphanSlots(ctx, seed, ordinalOfIP, expectedIPs, password, orphans)
	if fixErr := hr.clusterFix(ctx, seed); fixErr != nil {
		hr.logger.Warn("Failed to fix cluster after forgetting stale slot owner, continuing", "error", fixErr)
	}
	return nil
}

// recoverOrphanSlots covers again the slots of the stale slot owners that were just forgotten, giving each
// one's slots, as they were, to an empty primary. In an ephemeral cluster the replacement of a lost
// primary is a new node with no slots and no keys, so the cluster goes back to its layout, without the
// data of the lost shard. redis-cli --cluster fix gives every slot that has no keys to a random primary
// instead: one shard ends up spread over every node in thousands of one-slot ranges, and in a Rolling
// N+1 upgrade of a cluster without replicas the pods of the step in progress (the reserve and the pod
// being recycled) own slots at the same time, which the upgrade waits for ever to see in only one of them.
//
// Each lost primary's slots go to the empty primary on the pod that last held its node (the pod that
// replaces it, when Robin has seen the node on it), and otherwise to the empty primary of the lowest
// ordinal that is left; when there are fewer empty primaries than lost ones the slots are shared out in
// turn. It does nothing when there is no empty primary yet or an assignment fails; the slots are then left
// to cluster fix, as they were. It returns once the seed sees every slot covered, or after a few seconds.
func (hr *HealthReconciler) recoverOrphanSlots(
	ctx context.Context, seed *redis.Client, ordinalOfIP map[string]int, expectedIPs map[string]struct{},
	password string, orphans []orphanSlots,
) {
	// The replacement of a lost primary may still be completing its handshake with the seed: look for
	// an empty primary for a few seconds before giving up.
	var groups []slotGroup
	var targets []redis.ClusterNode
	deadline := time.Now().Add(hr.runtimeConfig.ClusterMeetWait())
	for {
		view, err := seed.GetClusterNodes(ctx)
		if err != nil {
			hr.logger.Warn("Cannot read the cluster to cover the slots of a lost primary, leaving them to cluster fix",
				"error", err)
			return
		}
		if groups = uncoveredSlotGroups(view, orphans); len(groups) == 0 {
			return
		}
		if targets = emptyPrimaries(view, expectedIPs); len(targets) > 0 || !time.Now().Before(deadline) {
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
	if len(targets) == 0 {
		hr.logger.Info("No empty primary to cover the slots of a lost primary, leaving them to cluster fix",
			"lostPrimaries", len(groups))
		return
	}
	sort.SliceStable(targets, func(i, j int) bool {
		return ordinalOfIP[targets[i].IP] < ordinalOfIP[targets[j].IP]
	})

	assigned := false
	used := map[string]bool{}
	for i, group := range groups {
		target := pickTarget(targets, ordinalOfIP, used, i, hr.lastOrdinal(group.id))
		used[target.ID] = true
		slots := group.slots
		client := hr.clientFactory(clientAddress(target), password)
		err := client.ClusterAddSlots(ctx, slots...)
		_ = client.Close()
		if err != nil {
			hr.logger.Warn("Failed to cover the slots of a lost primary on an empty primary, leaving them to cluster fix",
				"target", target.IP, "slots", len(slots), "error", err)
			continue
		}
		assigned = true
		hr.logger.Info("Covered the slots of a lost primary again on an empty primary",
			"target", target.IP, "slots", len(slots), "first", slots[0], "last", slots[len(slots)-1])
	}
	if !assigned {
		return
	}

	// cluster fix reads the cluster from the seed, which has to see the slots covered before it runs or it
	// would hand them out again.
	covered := time.Now().Add(recoverOrphanSlotsWait)
	for time.Now().Before(covered) {
		if info, err := seed.GetClusterInfo(ctx); err == nil && info.Raw()["cluster_slots_assigned"] == "16384" {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// recoverOrphanSlotsWait is how long recoverOrphanSlots waits for the seed to see every slot covered.
const recoverOrphanSlotsWait = 5 * time.Second

// orphanSlots is a stale slot owner that was forgotten: its node ID and the slot field of its entry.
type orphanSlots struct {
	id    string
	slots string
}

// slotGroup is the slots of a lost primary that nobody owns now, in slot order.
type slotGroup struct {
	id    string
	slots []int
}

// uncoveredSlotGroups returns, for each lost primary, the slots that no node of the view owns now, in slot
// order, and the groups sorted by their first slot.
func uncoveredSlotGroups(view []redis.ClusterNode, orphans []orphanSlots) []slotGroup {
	covered := make([]bool, clusterTotalSlots)
	for _, cn := range view {
		for _, r := range redis.OwnedSlotRanges(cn.Slots) {
			for s := r.Start; s <= r.End; s++ {
				covered[s] = true
			}
		}
	}
	var groups []slotGroup
	for _, o := range orphans {
		var slots []int
		for _, r := range redis.OwnedSlotRanges(o.slots) {
			for s := r.Start; s <= r.End; s++ {
				if !covered[s] {
					slots = append(slots, s)
				}
			}
		}
		if len(slots) > 0 {
			groups = append(groups, slotGroup{id: o.id, slots: slots})
		}
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i].slots[0] < groups[j].slots[0] })
	return groups
}

// pickTarget chooses the empty primary that takes the slots of a lost primary: the one on the ordinal where
// its node was last seen (lastOrdinal, -1 when unknown) if it is still free, otherwise the first free one
// (targets are in ordinal order), and when every one has taken a group, the next in turn.
func pickTarget(
	targets []redis.ClusterNode, ordinalOfIP map[string]int, used map[string]bool, turn, lastOrdinal int,
) redis.ClusterNode {
	if lastOrdinal >= 0 {
		for _, t := range targets {
			if !used[t.ID] && ordinalOfIP[t.IP] == lastOrdinal {
				return t
			}
		}
	}
	for _, t := range targets {
		if !used[t.ID] {
			return t
		}
	}
	return targets[turn%len(targets)]
}

// rememberOrdinals records the ordinal of the pod of every live node, by node ID.
func (hr *HealthReconciler) rememberOrdinals(liveAt map[string]string, ordinalOfIP map[string]int) {
	hr.ordinalsMu.Lock()
	defer hr.ordinalsMu.Unlock()
	if hr.ordinals == nil {
		hr.ordinals = map[string]int{}
	}
	for id, ip := range liveAt {
		if o, ok := ordinalOfIP[ip]; ok && o != math.MaxInt {
			hr.ordinals[id] = o
		}
	}
}

// lastOrdinal returns the ordinal of the pod where the node was last seen, or -1.
func (hr *HealthReconciler) lastOrdinal(id string) int {
	hr.ordinalsMu.Lock()
	defer hr.ordinalsMu.Unlock()
	if o, ok := hr.ordinals[id]; ok {
		return o
	}
	return -1
}

// emptyPrimaries returns the nodes of the view that can take over the slots of a lost primary: live pods that
// are connected primaries with no slots, no open slot and no failure flag.
func emptyPrimaries(view []redis.ClusterNode, expectedIPs map[string]struct{}) []redis.ClusterNode {
	var out []redis.ClusterNode
	for _, cn := range view {
		if _, live := expectedIPs[cn.IP]; !live || cn.IP == "" || !strings.Contains(cn.Flags, "master") ||
			hasAnyFlag(cn.Flags, "fail", "fail?", "noaddr", "handshake") ||
			cn.State != "connected" || strings.TrimSpace(cn.Slots) != "" {
			continue
		}
		out = append(out, cn)
	}
	return out
}

// podOrdinal returns the StatefulSet ordinal at the end of a pod name, or MaxInt when it has none, so that
// pods without one sort last.
func podOrdinal(name string) int {
	if i := strings.LastIndex(name, "-"); i >= 0 {
		if n, err := strconv.Atoi(name[i+1:]); err == nil {
			return n
		}
	}
	return math.MaxInt
}

// clusterFixTimeout bounds every redis-cli --cluster fix invocation (membership healing here, and
// the scale reconciler's pre-rebalance open-slot repair). A legitimate open-slot repair or slot
// re-cover completes in seconds; a fix that runs much longer is almost always blocked on the TCP
// connect of a dead pod's IP that still lingers in the gossip table (redis-cli's own connect timeout
// is very long, ~2 min). Bounding it here — well below the RebalanceTimeout used for genuine
// rebalances — caps the worst-case stall so the reconcile loop fails fast and re-evaluates against a
// fresher topology, instead of blocking for minutes on ghosts that will age out of gossip.
const clusterFixTimeout = 45 * time.Second

// clusterFix runs redis-cli --cluster fix from the given seed client, bounded by clusterFixTimeout
// (or the configured rebalance timeout when it is shorter). It both closes open (migrating/importing)
// slots and reassigns slots left uncovered after forgetting a slot-owning stale node.
func (hr *HealthReconciler) clusterFix(ctx context.Context, seed *redis.Client) error {
	timeout := clusterFixTimeout
	if rebalance := hr.runtimeConfig.RebalanceTimeout(); rebalance > 0 && rebalance < timeout {
		timeout = rebalance
	}
	fixCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if _, err := seed.ClusterFix(fixCtx); err != nil {
		return fmt.Errorf("cluster fix: %w", err)
	}
	return nil
}

// --- Remediation: Slot Coverage ---

// remediateSlotCoverage assigns missing slots to primaries.
func (hr *HealthReconciler) remediateSlotCoverage(ctx context.Context, report *health.Report, nodes []health.Node, password string) error {
	hr.logger.Info("Remediating slot coverage")

	// Identify primaries and their current slots
	type primaryInfo struct {
		addr     string
		id       string
		numSlots int
	}

	var primaries []primaryInfo
	assignedSlots := make(map[int]struct{})

	for _, cn := range report.ClusterNodes {
		if !strings.Contains(cn.Flags, "master") {
			continue
		}
		if cn.IP == "" {
			hr.logger.Warn("Skipping primary with empty IP in slot coverage remediation", "nodeID", cn.ID, "addr", cn.Addr)
			continue
		}
		ranges, err := redis.ParseOwnedSlotRanges(cn.Slots)
		if err != nil {
			continue
		}
		count := redis.CountSlots(ranges)
		primaries = append(primaries, primaryInfo{addr: cn.IP + ":6379", id: cn.ID, numSlots: count})
		for _, r := range ranges {
			for s := r.Start; s <= r.End; s++ {
				assignedSlots[s] = struct{}{}
			}
		}
	}

	if len(primaries) == 0 {
		return fmt.Errorf("no primaries found in cluster nodes")
	}

	// Find missing slots
	var missingSlots []int
	for s := range clusterTotalSlots {
		if _, ok := assignedSlots[s]; !ok {
			missingSlots = append(missingSlots, s)
		}
	}

	if len(missingSlots) == 0 {
		hr.logger.Info("No missing slots found")
		return nil
	}

	sort.Ints(missingSlots)
	hr.logger.Info("Found missing slots", "count", len(missingSlots))

	// Distribute missing slots among primaries: fill up nodes that need more
	slotsPerPrimary := int(math.Ceil(float64(clusterTotalSlots) / float64(len(primaries))))

	// Sort primaries by current slot count (ascending) to fill emptier ones first
	sort.Slice(primaries, func(i, j int) bool {
		return primaries[i].numSlots < primaries[j].numSlots
	})

	slotIdx := 0
	for i := range primaries {
		if slotIdx >= len(missingSlots) {
			break
		}

		needed := slotsPerPrimary - primaries[i].numSlots
		if needed <= 0 {
			continue
		}

		// Last primary gets all remaining
		end := slotIdx + needed
		if i == len(primaries)-1 || end > len(missingSlots) {
			end = len(missingSlots)
		}

		slotsToAssign := missingSlots[slotIdx:end]
		if len(slotsToAssign) == 0 {
			continue
		}

		client := hr.clientFactory(primaries[i].addr, password)
		err := client.ClusterAddSlots(ctx, slotsToAssign...)
		_ = client.Close()
		if err != nil {
			if strings.Contains(err.Error(), "already busy") {
				// Config disagreement: the seed thinks slots are unassigned, but
				// the target node sees them as owned by someone. Resolve via SETSLOT.
				hr.logger.Warn("Slot already busy, resolving config disagreement",
					"target", primaries[i].addr, "slots", len(slotsToAssign), "error", err)
				if resolveErr := hr.resolveSlotDisagreement(ctx, nodes, password, missingSlots); resolveErr != nil {
					return fmt.Errorf("resolving slot disagreement: %w", resolveErr)
				}
				// All missing slots handled via SETSLOT, stop ADDSLOTS loop.
				break
			}
			return fmt.Errorf("assigning slots to %s: %w", primaries[i].addr, err)
		}

		hr.logger.Info("Assigned missing slots to primary",
			"primary", primaries[i].addr, "count", len(slotsToAssign))
		slotIdx = end
	}

	// Wait for convergence
	meetWait := hr.runtimeConfig.ClusterMeetWait()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(meetWait):
	}

	hr.logger.Info("Slot coverage remediation complete")
	return nil
}

// resolveSlotDisagreement handles the case where the seed node thinks slots are
// unassigned but other nodes still see them as owned. It queries all nodes to find
// the actual owner (by highest epoch/majority) and forces agreement via CLUSTER SETSLOT NODE.
func (hr *HealthReconciler) resolveSlotDisagreement(ctx context.Context, nodes []health.Node, password string, disputedSlots []int) error {
	const perNodeTimeout = 5 * time.Second

	// Build a lookup set for fast slot membership check.
	disputedSet := make(map[int]struct{}, len(disputedSlots))
	for _, s := range disputedSlots {
		disputedSet[s] = struct{}{}
	}

	// Query all nodes to find who owns each disputed slot.
	// ownerInfo: slot -> (nodeID with highest epoch/votes)
	type candidate struct {
		nodeID string
		epoch  int
		votes  int
	}
	slotOwners := make(map[int]*candidate)

	for _, node := range nodes {
		queryCtx, cancel := context.WithTimeout(ctx, perNodeTimeout)
		client := hr.clientFactory(node.Addr, password)
		clusterNodes, err := client.GetClusterNodes(queryCtx)
		_ = client.Close()
		cancel()
		if err != nil {
			continue
		}
		for _, cn := range clusterNodes {
			if !strings.Contains(cn.Flags, "master") {
				continue
			}
			ranges, err := redis.ParseOwnedSlotRanges(cn.Slots)
			if err != nil {
				continue
			}
			for _, rng := range ranges {
				for slot := rng.Start; slot <= rng.End; slot++ {
					if _, disputed := disputedSet[slot]; !disputed {
						continue
					}
					existing := slotOwners[slot]
					if existing == nil {
						slotOwners[slot] = &candidate{nodeID: cn.ID, epoch: cn.Epoch, votes: 1}
					} else if cn.ID == existing.nodeID {
						existing.votes++
						if cn.Epoch > existing.epoch {
							existing.epoch = cn.Epoch
						}
					} else if cn.Epoch > existing.epoch || (cn.Epoch == existing.epoch && 1 > existing.votes) {
						slotOwners[slot] = &candidate{nodeID: cn.ID, epoch: cn.Epoch, votes: 1}
					}
				}
			}
		}
	}

	if len(slotOwners) == 0 {
		return fmt.Errorf("no owner found for disputed slots across any node")
	}

	hr.logger.Info("Resolving slot disagreement via CLUSTER SETSLOT",
		"disputedSlots", len(disputedSlots), "ownersFound", len(slotOwners))

	// Force agreement on all nodes using CLUSTER SETSLOT <slot> NODE <owner>.
	var setSlotErrors int
	for _, node := range nodes {
		setCtx, cancel := context.WithTimeout(ctx, perNodeTimeout)
		client := hr.clientFactory(node.Addr, password)
		for slot, owner := range slotOwners {
			if err := client.ClusterSetSlotNode(setCtx, slot, owner.nodeID); err != nil {
				setSlotErrors++
			}
		}
		_ = client.Close()
		cancel()
	}

	// For slots that had no owner from any node (truly unassigned everywhere),
	// assign them to the first primary via ADDSLOTS.
	var trulyMissing []int
	for _, s := range disputedSlots {
		if _, found := slotOwners[s]; !found {
			trulyMissing = append(trulyMissing, s)
		}
	}
	if len(trulyMissing) > 0 {
		// Pick the first node to own these truly missing slots.
		client := hr.clientFactory(nodes[0].Addr, password)
		if err := client.ClusterAddSlots(ctx, trulyMissing...); err != nil {
			_ = client.Close()
			return fmt.Errorf("assigning truly missing slots to %s: %w", nodes[0].Addr, err)
		}
		_ = client.Close()
	}

	if setSlotErrors > 0 {
		hr.logger.Warn("Some CLUSTER SETSLOT commands failed during slot disagreement resolution",
			"errors", setSlotErrors)
	}

	hr.logger.Info("Slot disagreement resolution complete", "resolvedViaSetSlot", len(slotOwners), "trulyMissing", len(trulyMissing))
	return nil
}

// --- Remediation: Replica Spread ---

// replicaInfo describes a replica node in the cluster topology.
type replicaInfo struct {
	id        string
	addr      string
	primaryID string
}

// listedAddr returns the address at which a node of the view serves its clients.
func listedAddr(cn redis.ClusterNode) string {
	if addr, _, ok := strings.Cut(cn.Addr, "@"); ok && strings.HasPrefix(addr, cn.IP+":") {
		return addr
	}
	return fmt.Sprintf("%s:%d", cn.IP, redis.DefaultPort)
}

// remediateReplicaSpread fixes the replica-to-primary mapping. It returns true when it
// reshaped the cluster topology (promoted or demoted nodes), signalling the caller to
// defer the remaining health checks to the next cycle so they run against fresh state.
func (hr *HealthReconciler) remediateReplicaSpread(ctx context.Context, report *health.Report, nodes []health.Node, password string, desiredPrimaries, desiredReplicasPerPrimary int) (bool, error) {
	hr.logger.Info("Remediating replica spread")

	// Identify primaries and replicas from cluster state
	primaryIDs := make(map[string]string) // id -> addr
	var replicas []replicaInfo

	for _, cn := range report.ClusterNodes {
		if cn.IP == "" {
			hr.logger.Warn("Skipping node with empty IP in replica spread remediation", "nodeID", cn.ID, "addr", cn.Addr)
			continue
		}
		if strings.Contains(cn.Flags, "master") {
			primaryIDs[cn.ID] = listedAddr(cn)
		} else if strings.Contains(cn.Flags, "slave") {
			replicas = append(replicas, replicaInfo{
				id:        cn.ID,
				addr:      listedAddr(cn),
				primaryID: cn.Primary,
			})
		}
	}

	// If primary count doesn't match desired, check for failover scenario
	if len(primaryIDs) != desiredPrimaries {
		if len(primaryIDs) > desiredPrimaries {
			// Failover scenario: a replica was promoted and the replacement pod joined as an empty primary.
			// Demote empty primaries (0 slots, not importing/migrating) to replicas of primaries that need them.
			return hr.remediateExcessPrimaries(ctx, report, primaryIDs, replicas, password, desiredPrimaries, desiredReplicasPerPrimary)
		}
		// Fewer primaries than desired. If the cluster carries surplus replicas (more
		// replicas than the target topology requires), promote them to empty primaries so
		// the cluster can reach the desired primary count and a later balance step can
		// distribute slots onto them. Without this, a chaos event that leaves the cluster
		// with too few primaries but an extra replica (e.g. a node that rejoined as a
		// replica during scale-up) deadlocks: replica spread stays broken forever because
		// nothing ever promotes the surplus replica.
		return hr.remediatePrimaryDeficit(ctx, primaryIDs, replicas, nodes, password, desiredPrimaries, desiredReplicasPerPrimary)
	}

	// Count replicas per primary
	replicaCount := make(map[string]int)
	var orphaned []replicaInfo     // replicas pointing to unknown primaries
	var overAssigned []replicaInfo // excess replicas from primaries with too many

	for _, r := range replicas {
		if _, exists := primaryIDs[r.primaryID]; !exists {
			orphaned = append(orphaned, r)
		} else {
			replicaCount[r.primaryID]++
		}
	}

	// A primary with too many replicas gives up the first ones of the list, whose data the new primary replaces: the ones
	// that hold a complete copy go last (redkey-robin#237), and among equals the ones on its node go first.
	nodesOf := hr.podPlacements(ctx)
	if slices.ContainsFunc(replicas, func(r replicaInfo) bool { return replicaCount[r.primaryID] > desiredReplicasPerPrimary }) {
		replicas = hr.syncedReplicasLast(ctx, nodesOf.sharedNodeFirst(replicas, primaryIDs), password)
	}

	// Find primaries with too many replicas (collect excess)
	for _, r := range replicas {
		if _, exists := primaryIDs[r.primaryID]; !exists {
			continue
		}
		if replicaCount[r.primaryID] > desiredReplicasPerPrimary {
			overAssigned = append(overAssigned, r)
			replicaCount[r.primaryID]--
		}
	}

	// Find primaries that need more replicas
	var needsReplicas []string // primary IDs needing replicas
	for id := range primaryIDs {
		deficit := desiredReplicasPerPrimary - replicaCount[id]
		for range deficit {
			needsReplicas = append(needsReplicas, id)
		}
	}

	// Available replicas to reassign: orphaned + overAssigned
	available := append(orphaned, overAssigned...)

	if len(available) < len(needsReplicas) {
		hr.logger.Warn("Not enough replicas to fully remediate spread",
			"available", len(available), "needed", len(needsReplicas))
	}

	// Reassign replicas: which ones move is decided above, the nodes only decide where each one goes.
	reassignCount := min(len(available), len(needsReplicas))
	slices.Sort(needsReplicas)
	slotOf := matchApart(reassignCount, len(needsReplicas), reassignCount, func(r, s int) bool {
		return nodesOf.apart(available[r].addr, primaryIDs[needsReplicas[s]])
	})
	for i := range reassignCount {
		replica := available[i]
		targetPrimaryID := needsReplicas[slotOf[i]]

		hr.logger.Info("Reassigning replica to primary",
			"replica", replica.addr, "replicaID", replica.id,
			"fromPrimary", replica.primaryID, "toPrimary", targetPrimaryID)

		client := hr.clientFactory(replica.addr, password)
		if err := client.ClusterReplicateGuarded(ctx, targetPrimaryID); err != nil {
			_ = client.Close()
			return false, fmt.Errorf("replicating %s to primary %s: %w", replica.addr, targetPrimaryID, err)
		}
		_ = client.Close()
	}

	if reassignCount > 0 {
		hr.logger.Info("Replica spread remediation complete", "reassigned", reassignCount)
	} else {
		hr.logger.Info("No replica reassignment needed")
	}

	// Reassigning replicas only changes which primary a replica follows; it does not
	// change primary/replica counts, so the remaining health checks may safely proceed.
	return false, nil
}

// RemediateReplicaTopology validates the cluster's primary/replica distribution against the
// desired topology and remediates it if wrong. It is the operation-time counterpart of the
// replica-spread step in Reconcile: the scaling and upgrade reconcilers call it just before
// declaring an operation complete, so a cluster never reaches Ready with the wrong number of
// primaries or with a primary that has the wrong number of replicas — a state that a pod
// recreated mid-operation can leave behind when it rejoins with the wrong role, and which
// the slot/state checks in verifyCluster do not catch.
//
// It returns ok=true when the topology already matches (nothing to do). Otherwise it runs
// the replica-spread remediation and returns ok=false, with changed indicating whether a fix
// was applied, so the caller can requeue and re-check on the next cycle.
func (hr *HealthReconciler) RemediateReplicaTopology(ctx context.Context, nodes []health.Node, password string, desiredPrimaries, desiredReplicasPerPrimary int) (ok bool, changed bool, err error) {
	if len(nodes) == 0 {
		return false, false, fmt.Errorf("no nodes provided for replica topology check")
	}

	// Read the current cluster view from the first reachable node.
	var clusterNodes []redis.ClusterNode
	for _, n := range nodes {
		client := hr.clientFactory(n.Addr, password)
		cn, e := client.GetClusterNodes(ctx)
		_ = client.Close()
		if e == nil && len(cn) > 0 {
			clusterNodes = cn
			break
		}
	}
	if len(clusterNodes) == 0 {
		return false, false, fmt.Errorf("no reachable node to read cluster topology")
	}

	if health.ReplicaSpreadOK(clusterNodes, desiredPrimaries, desiredReplicasPerPrimary) {
		return true, false, nil
	}

	hr.logger.Info("Replica topology does not match desired, remediating",
		"desiredPrimaries", desiredPrimaries, "desiredReplicasPerPrimary", desiredReplicasPerPrimary)
	report := &health.Report{ClusterNodes: clusterNodes}
	changed, err = hr.remediateReplicaSpread(ctx, report, nodes, password, desiredPrimaries, desiredReplicasPerPrimary)
	return false, changed, err
}

// remediateExcessPrimaries handles the case where more primaries exist than desired —
// typically after a failover where a replica was promoted and the replacement pod joined
// as an empty master, but also after a topology corruption / split-brain that leaves a
// surplus primary still holding slots.
//
// It prefers demoting EMPTY primaries (no data to move) to replicas of primaries that lack
// them: the slot owners first, and then the empty primaries that stay because there are fewer
// slot owners than primaries desired (redkey-robin#263). When there are no empty primaries to demote but a surplus still holds slots, it
// drains the surplus primaries' slots with a weight-0 rebalance so they become empty and
// can be demoted on a subsequent cycle. This mirrors the old robin's convertNodesToReplica
// (drain-then-convert) and guarantees the replica-topology gate can always converge instead
// of deadlocking on a slot-owning excess primary.
func (hr *HealthReconciler) remediateExcessPrimaries(
	ctx context.Context,
	report *health.Report,
	primaryIDs map[string]string,
	replicas []replicaInfo,
	password string,
	desiredPrimaries, desiredReplicasPerPrimary int,
) (bool, error) {
	excess := len(primaryIDs) - desiredPrimaries
	if excess <= 0 {
		return false, nil
	}
	hr.logger.Info("Detected excess primaries, remediating",
		"actual", len(primaryIDs), "desired", desiredPrimaries, "excess", excess)

	// Classify primaries into empty (0 slots, no in-flight migration) and non-empty (slot
	// owners, with their slot count for deterministic drain selection).
	type primaryNode struct {
		id    string
		addr  string
		slots int
		live  bool
	}
	var emptyPrimaries, nonEmptyPrimaries []primaryNode
	for _, cn := range report.ClusterNodes {
		if cn.IP == "" || !strings.Contains(cn.Flags, "master") {
			continue
		}
		pn := primaryNode{
			id: cn.ID, addr: listedAddr(cn),
			live: cn.State == "connected" && !hasAnyFlag(cn.Flags, "fail", "fail?", "noaddr", "handshake"),
		}
		// A node with an in-flight migration marker ('[') is treated as non-empty so we
		// never demote a node mid-migration.
		if strings.Contains(cn.Slots, "[") {
			nonEmptyPrimaries = append(nonEmptyPrimaries, pn)
			continue
		}
		parsed, err := redis.ParseSlotRanges(cn.Slots)
		if err == nil {
			pn.slots = redis.CountSlots(parsed)
		}
		if pn.slots > 0 {
			nonEmptyPrimaries = append(nonEmptyPrimaries, pn)
		} else {
			emptyPrimaries = append(emptyPrimaries, pn)
		}
	}

	// Prefer demoting empty primaries: they carry no data, so demotion is instant.
	if len(emptyPrimaries) > 0 {
		replicaCount := make(map[string]int)
		for _, r := range replicas {
			replicaCount[r.primaryID]++
		}
		missingReplicas := func(primaries []primaryNode) []string {
			var ids []string
			for _, p := range primaries {
				for range desiredReplicasPerPrimary - replicaCount[p.id] {
					ids = append(ids, p.id)
				}
			}
			slices.Sort(ids)
			return ids
		}
		nodesOf := hr.podPlacements(ctx)
		demoted := 0
		// demote makes at most limit of the candidates replicas of the primaries in targets, and returns the others.
		demote := func(candidates []primaryNode, targets []string, limit int) ([]primaryNode, error) {
			slotOf := matchApart(len(candidates), len(targets), limit, func(r, s int) bool {
				return nodesOf.apart(candidates[r].addr, primaryIDs[targets[s]])
			})
			var left []primaryNode
			for i, ep := range candidates {
				if slotOf[i] < 0 {
					left = append(left, ep)
					continue
				}
				targetPrimaryID := targets[slotOf[i]]
				hr.logger.Info("Demoting empty primary to replica",
					"emptyPrimary", ep.addr, "emptyPrimaryID", ep.id,
					"targetPrimary", targetPrimaryID)

				client := hr.clientFactory(ep.addr, password)
				err := client.ClusterReplicateGuarded(ctx, targetPrimaryID)
				_ = client.Close()
				if err != nil {
					return nil, fmt.Errorf("demoting %s to replica of %s: %w", ep.addr, targetPrimaryID, err)
				}
				demoted++
			}
			return left, nil
		}

		// A node that does not answer can neither be demoted nor take a replica. The ones with replicas go last, so
		// that they are the ones that stay.
		candidates := slices.DeleteFunc(slices.Clone(emptyPrimaries), func(p primaryNode) bool { return !p.live })
		slices.SortStableFunc(candidates, func(a, b primaryNode) int {
			return cmp.Compare(replicaCount[a.id], replicaCount[b.id])
		})
		candidates, err := demote(candidates, missingReplicas(nonEmptyPrimaries), excess)
		if err != nil {
			return false, err
		}
		stay := max(desiredPrimaries-len(nonEmptyPrimaries), 0)
		if surplus := min(excess-demoted, len(candidates)-stay); surplus > 0 {
			if _, err := demote(candidates[:surplus], missingReplicas(candidates[surplus:]), surplus); err != nil {
				return false, err
			}
		}
		if remaining := min(excess, len(emptyPrimaries)) - demoted; remaining > 0 {
			hr.logger.Warn("Some empty primaries could not be demoted: they do not answer, or no primary needs a replica",
				"demoted", demoted, "remaining", remaining)
		}

		hr.logger.Info("Excess primary demotion complete", "demoted", demoted)
		// Demoting reshapes the topology; defer the re-check to the next cycle. If excess
		// remains (fewer empties than surplus), a later cycle drains the slot-owning surplus.
		return demoted > 0, nil
	}

	// No empty primaries, but a surplus of slot-owning primaries remains. Drain the surplus
	// primaries (fewest slots first, to minimise data movement) so they become empty and can
	// be demoted next cycle. Never drain below desiredPrimaries.
	sort.Slice(nonEmptyPrimaries, func(i, j int) bool {
		return nonEmptyPrimaries[i].slots < nonEmptyPrimaries[j].slots
	})
	drainCount := excess
	if drainCount > len(nonEmptyPrimaries)-1 {
		drainCount = len(nonEmptyPrimaries) - 1
	}
	if drainCount <= 0 {
		hr.logger.Warn("Excess primaries but none can be safely drained, skipping",
			"nonEmptyPrimaries", len(nonEmptyPrimaries))
		return false, nil
	}

	drainSet := make(map[string]struct{}, drainCount)
	drainIDs := make([]string, 0, drainCount)
	for i := range drainCount {
		drainIDs = append(drainIDs, nonEmptyPrimaries[i].id)
		drainSet[nonEmptyPrimaries[i].id] = struct{}{}
	}

	// Seed the rebalance from a keeper primary (one not being drained) so its slots have
	// a destination.
	var seedAddr string
	for id, addr := range primaryIDs {
		if _, draining := drainSet[id]; !draining {
			seedAddr = addr
			break
		}
	}
	if seedAddr == "" {
		return false, fmt.Errorf("no keeper primary available to seed drain rebalance")
	}

	hr.logger.Info("Draining surplus primaries so they can be demoted next cycle",
		"drainCount", drainCount, "drainIDs", drainIDs)
	if err := hr.drainPrimaries(ctx, seedAddr, password, drainIDs); err != nil {
		return false, fmt.Errorf("draining surplus primaries: %w", err)
	}
	return true, nil
}

// drainPrimaries moves all slots off the given primaries (by node ID) onto the remaining
// primaries via a weight-0 rebalance seeded from seedAddr, bounded by the configured
// rebalance timeout. The drained nodes end up as empty masters, ready to be demoted to
// replicas.
func (hr *HealthReconciler) drainPrimaries(ctx context.Context, seedAddr, password string, drainIDs []string) error {
	weights := make(map[string]int, len(drainIDs))
	for _, id := range drainIDs {
		weights[id] = 0
	}

	rebalanceCtx := ctx
	if timeout := hr.runtimeConfig.RebalanceTimeout(); timeout > 0 {
		var cancel context.CancelFunc
		rebalanceCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	client := hr.clientFactory(seedAddr, password)
	defer func() { _ = client.Close() }()

	if _, err := client.ClusterRebalanceWithWeights(rebalanceCtx, weights); err != nil {
		return fmt.Errorf("weight-0 rebalance from %s: %w", seedAddr, err)
	}
	return nil
}

// remediatePrimaryDeficit handles the case where the cluster has fewer primaries than
// desired but still carries replicas that can be promoted. This occurs after chaos events
// (e.g. pod deletion during scale-up) leave a node attached as a replica instead of
// becoming the expected empty primary, which would otherwise deadlock the health
// reconciler: replica spread stays broken forever because no other step promotes the
// surplus replica.
//
// Surplus replicas (those beyond what the target topology requires) are promoted to empty
// primaries by detaching them from replication via CLUSTER RESET (soft) and re-MEETing
// them, mirroring the original robin's convertNodesToPrimary flow. A later reconciliation
// cycle then rebalances slots onto the newly empty primaries. If there are no surplus
// replicas, the deficit must be resolved by adding pods (scale-up), which is outside the
// health reconciler's scope, so it skips.
//
// It returns true when it promoted at least one replica, signalling the caller to defer
// the remaining health checks to the next cycle.
func (hr *HealthReconciler) remediatePrimaryDeficit(
	ctx context.Context,
	primaryIDs map[string]string,
	replicas []replicaInfo,
	nodes []health.Node,
	password string,
	desiredPrimaries, desiredReplicasPerPrimary int,
) (bool, error) {
	deficit := desiredPrimaries - len(primaryIDs)

	// Replicas beyond the target topology's needs are surplus and may be promoted. The
	// rest are still required to satisfy replica spread once the primary count recovers.
	desiredReplicaTotal := desiredPrimaries * desiredReplicasPerPrimary
	surplus := len(replicas) - desiredReplicaTotal
	if surplus <= 0 {
		hr.logger.Info("Primary count below desired and no surplus replicas to promote, skipping replica spread remediation",
			"actual", len(primaryIDs), "desired", desiredPrimaries, "replicas", len(replicas))
		return false, nil
	}

	promoteCount := min(deficit, surplus)
	hr.logger.Info("Primary count below desired, promoting surplus replicas to empty primaries",
		"actual", len(primaryIDs), "desired", desiredPrimaries,
		"surplusReplicas", surplus, "promoting", promoteCount)

	// With as many replicas as are needed there is nothing to choose, and nobody is asked.
	if promoteCount < len(replicas) {
		replicas = hr.syncedReplicasLast(ctx, replicas, password)
	}
	chosen := pickSurplusReplicas(replicas, primaryIDs, desiredReplicasPerPrimary, promoteCount)

	// Detach each selected replica into a standalone empty master via CLUSTER RESET SOFT.
	promoted := make([]replicaInfo, 0, promoteCount)
	for _, r := range chosen {
		hr.logger.Info("Promoting replica to empty primary",
			"replica", r.addr, "replicaID", r.id, "fromPrimary", r.primaryID)

		client := hr.clientFactory(r.addr, password)
		if err := client.ClusterReset(ctx, false); err != nil {
			_ = client.Close()
			return false, fmt.Errorf("resetting replica %s to empty primary: %w", r.addr, err)
		}
		_ = client.Close()
		promoted = append(promoted, r)
	}

	if len(promoted) == 0 {
		return false, nil
	}

	// Re-MEET the reset nodes so they rejoin the cluster as empty primaries, then wait for
	// gossip convergence before the next cycle rebalances slots onto them.
	hr.meetResetReplicas(ctx, promoted, nodes, password)

	meetWait := hr.runtimeConfig.ClusterMeetWait()
	hr.logger.Info("Waiting for gossip convergence after promoting replicas", "duration", meetWait)
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-time.After(meetWait):
	}

	hr.logger.Info("Replica promotion complete, deferring rebalance to next cycle", "promoted", len(promoted))
	return true, nil
}

// meetResetReplicas re-introduces nodes that were just reset into empty primaries by
// issuing CLUSTER MEET toward each of them from every other cluster member, so gossip
// re-admits them. Meets are best-effort: a single peer failure is logged and tolerated
// because any successful meet is enough for the node to rejoin.
func (hr *HealthReconciler) meetResetReplicas(ctx context.Context, resetNodes []replicaInfo, nodes []health.Node, password string) {
	resetIPs := make(map[string]struct{}, len(resetNodes))
	for _, r := range resetNodes {
		resetIPs[extractIP(r.addr)] = struct{}{}
	}

	for _, r := range resetNodes {
		targetIP := extractIP(r.addr)
		for _, node := range nodes {
			peerIP := extractIP(node.Addr)
			if peerIP == "" {
				continue
			}
			if _, isReset := resetIPs[peerIP]; isReset {
				continue // don't meet from a node we just reset
			}
			peerClient := hr.clientFactory(node.Addr, password)
			if meetErr := peerClient.ClusterMeet(ctx, targetIP, redis.DefaultPort); meetErr != nil {
				hr.logger.Warn("Failed to meet promoted node from peer",
					"peer", node.Addr, "target", targetIP, "error", meetErr)
			}
			_ = peerClient.Close()
		}
	}
}

// --- Remediation: Cluster Check (Fix) ---

// remediateClusterCheck runs redis-cli --cluster fix to repair cluster issues.
// It attempts the fix from each node in the cluster, since nodes may have different
// views of the configuration. If all attempts fail, it returns nil so the pipeline
// can continue to the balance step (which may resolve the underlying issue).
func (hr *HealthReconciler) remediateClusterCheck(ctx context.Context, nodes []health.Node, password string) error {
	hr.logger.Info("Remediating cluster check issues with redis-cli --cluster fix")

	if len(nodes) == 0 {
		return fmt.Errorf("no nodes available for cluster fix")
	}

	timeout := hr.runtimeConfig.ClusterCommandTimeout()

	var lastErr error
	for _, node := range nodes {
		fixCtx, cancel := context.WithTimeout(ctx, timeout)
		client := hr.clientFactory(node.Addr, password)

		result, err := client.ClusterFix(fixCtx)
		_ = client.Close()
		cancel()

		if err == nil {
			hr.logger.Info("Cluster fix completed",
				"node", node.Addr,
				"exitCode", result.CommandCodeOutput,
				"output", truncateOutput(result.Output, 500))
			return nil
		}

		hr.logger.Warn("Cluster fix failed on node, trying next",
			"node", node.Addr, "error", err)
		lastErr = err
	}

	// All nodes failed — try to resolve config disagreement directly.
	hr.logger.Warn("Cluster fix failed on all nodes, attempting config disagreement resolution",
		"lastError", lastErr, "nodesAttempted", len(nodes))

	if resolveErr := hr.resolveConfigDisagreement(ctx, nodes, password); resolveErr != nil {
		hr.logger.Warn("Config disagreement resolution failed", "error", resolveErr)
		return fmt.Errorf("cluster fix failed on all %d nodes: %w", len(nodes), lastErr)
	}

	hr.logger.Info("Config disagreement resolved via CLUSTER SETSLOT")
	return nil
}

// resolveConfigDisagreement queries CLUSTER NODES from all nodes and forces
// agreement on disputed slots using CLUSTER SETSLOT <slot> NODE <owner>.
// This handles the case where nodes disagree about slot ownership after a
// reshard/migration, which redis-cli --cluster fix cannot resolve.
func (hr *HealthReconciler) resolveConfigDisagreement(ctx context.Context, nodes []health.Node, password string) error {
	if len(nodes) < 2 {
		return fmt.Errorf("need at least 2 nodes to resolve disagreement")
	}

	// Use a short per-node timeout for CLUSTER NODES queries (not the CLI timeout).
	const perNodeTimeout = 5 * time.Second

	// Step 1: Query CLUSTER NODES from all nodes to build per-node slot maps.
	type nodeView struct {
		addr         string
		clusterNodes []redis.ClusterNode
	}
	views := make([]nodeView, 0, len(nodes))
	for _, node := range nodes {
		queryCtx, cancel := context.WithTimeout(ctx, perNodeTimeout)
		client := hr.clientFactory(node.Addr, password)
		clusterNodes, err := client.GetClusterNodes(queryCtx)
		_ = client.Close()
		cancel()
		if err != nil {
			hr.logger.Warn("Failed to query CLUSTER NODES for disagreement resolution",
				"node", node.Addr, "error", err)
			continue
		}
		views = append(views, nodeView{addr: node.Addr, clusterNodes: clusterNodes})
	}

	if len(views) < 2 {
		return fmt.Errorf("could not query enough nodes for disagreement resolution")
	}

	// Step 2: Build slot ownership map from each node's perspective.
	// For each slot, collect the owner claimed by each view.
	// The "correct" owner is determined by highest epoch.
	const totalSlots = 16384
	type ownerCandidate struct {
		nodeID string
		epoch  int
		votes  int
	}

	// Build a map: slot -> ownerID -> (epoch, vote count)
	slotCandidates := make(map[int]map[string]*ownerCandidate)

	for _, view := range views {
		for _, cn := range view.clusterNodes {
			if !strings.Contains(cn.Flags, "master") {
				continue
			}
			ranges, err := redis.ParseOwnedSlotRanges(cn.Slots)
			if err != nil {
				continue
			}
			for _, rng := range ranges {
				for slot := rng.Start; slot <= rng.End; slot++ {
					if slotCandidates[slot] == nil {
						slotCandidates[slot] = make(map[string]*ownerCandidate)
					}
					if slotCandidates[slot][cn.ID] == nil {
						slotCandidates[slot][cn.ID] = &ownerCandidate{nodeID: cn.ID, epoch: cn.Epoch}
					}
					slotCandidates[slot][cn.ID].votes++
					if cn.Epoch > slotCandidates[slot][cn.ID].epoch {
						slotCandidates[slot][cn.ID].epoch = cn.Epoch
					}
				}
			}
		}
	}

	// Step 3: Find disputed slots (where not all views agree on the same owner).
	// For each disputed slot, pick the owner with the highest epoch (tie-break: most votes).
	type slotFix struct {
		slot    int
		ownerID string
	}
	var fixes []slotFix

	for slot := 0; slot < totalSlots; slot++ {
		candidates := slotCandidates[slot]
		if len(candidates) <= 1 {
			continue // all agree (or uncovered — handled elsewhere)
		}
		// Multiple candidates for this slot — pick best.
		var best *ownerCandidate
		for _, c := range candidates {
			if best == nil || c.epoch > best.epoch || (c.epoch == best.epoch && c.votes > best.votes) {
				best = c
			}
		}
		if best != nil {
			fixes = append(fixes, slotFix{slot: slot, ownerID: best.nodeID})
		}
	}

	// Also find slots that are uncovered (no candidate at all from any view).
	// This shouldn't normally happen if slotsCoveredOK=true, but handle it.

	if len(fixes) == 0 {
		return fmt.Errorf("no disputed slots found, cannot resolve disagreement")
	}

	hr.logger.Info("Found disputed slots, forcing agreement",
		"disputedSlots", len(fixes))

	// Step 4: Send CLUSTER SETSLOT <slot> NODE <owner> to ALL nodes.
	var setSlotErrors int
	for _, node := range nodes {
		setCtx, cancel := context.WithTimeout(ctx, perNodeTimeout)
		client := hr.clientFactory(node.Addr, password)
		for _, fix := range fixes {
			if err := client.ClusterSetSlotNode(setCtx, fix.slot, fix.ownerID); err != nil {
				setSlotErrors++
				// Don't fail on individual slot errors — continue best effort.
			}
		}
		_ = client.Close()
		cancel()
	}

	if setSlotErrors > 0 {
		hr.logger.Warn("Some CLUSTER SETSLOT commands failed",
			"errors", setSlotErrors, "totalCommands", len(fixes)*len(nodes))
	}

	hr.logger.Info("Config disagreement resolution complete",
		"fixedSlots", len(fixes), "errors", setSlotErrors)
	return nil
}

// --- Remediation: Balance ---

// remediateBalance runs redis-cli --cluster rebalance to distribute slots evenly.
func (hr *HealthReconciler) remediateBalance(ctx context.Context, nodes []health.Node, password string) error {
	hr.logger.Info("Remediating cluster balance with redis-cli --cluster rebalance")

	if len(nodes) == 0 {
		return fmt.Errorf("no nodes available for cluster rebalance")
	}

	timeout := hr.runtimeConfig.RebalanceTimeout()
	rebalanceCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	seedAddr := nodes[0].Addr
	client := hr.clientFactory(seedAddr, password)
	defer func() { _ = client.Close() }()

	result, err := client.ClusterRebalance(rebalanceCtx)
	if err != nil {
		return fmt.Errorf("redis-cli --cluster rebalance on %s: %w", seedAddr, err)
	}

	hr.logger.Info("Cluster rebalance completed",
		"exitCode", result.CommandCodeOutput,
		"output", truncateOutput(result.Output, 500))

	return nil
}

// --- Helpers ---

// clientAddress returns the host:port clients reach a node of CLUSTER NODES at: its address without
// the cluster bus port, or the default port when the entry carries none.
func clientAddress(cn redis.ClusterNode) string {
	addr, _, _ := strings.Cut(cn.Addr, "@")
	if _, _, err := net.SplitHostPort(addr); err == nil {
		return addr
	}
	return fmt.Sprintf("%s:%d", cn.IP, redis.DefaultPort)
}

func extractIP(addr string) string {
	if idx := strings.Index(addr, ":"); idx > 0 {
		return addr[:idx]
	}
	return addr
}

func truncateOutput(output string, maxLen int) string {
	if len(output) <= maxLen {
		return output
	}
	return output[:maxLen] + "...(truncated)"
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
