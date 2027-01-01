// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"syscall"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

const (
	// DefaultPort is the default Redis port.
	DefaultPort = 6379
)

// Client wraps a go-redis client for a single Redis node.
type Client struct {
	client   *goredis.Client
	addr     string
	password string
	// pollTasks replaces the read of the migration tasks of the cluster, for the tests of the stall watch.
	pollTasks func(ctx context.Context) ([]MigrationTask, error)
}

// NewClient creates a new Redis client connected to the given address.
// Pool is limited to a single connection since Robin uses clients sequentially.
//
// The deadline of the context of a call bounds it: without ContextTimeoutEnabled go-redis ignores it and waits for
// ReadTimeout on every attempt, so an operation that Robin bounds to a few seconds took 20 s or more against a Redis
// whose event loop is blocked (which accepts the connection and never answers), and every reconcile cycle waited for
// it several times (redkey-robin#146).
func NewClient(addr, password string) *Client {
	opts := clientOptions(addr, password)
	return &Client{
		client:   goredis.NewClient(opts),
		addr:     addr,
		password: password,
	}
}

// clientOptions are the options of every connection to a Redis node. An address that does not answer costs one
// DialTimeout: go-redis dials five times by default, so a command to a pod that is gone took 25 s, in which Robin
// repaired nothing (redkey-robin#265).
func clientOptions(addr, password string) *goredis.Options {
	opts := &goredis.Options{
		Addr:                  addr,
		Password:              password,
		PoolSize:              1,
		MaxIdleConns:          1,
		DialTimeout:           5 * time.Second,
		DialerRetries:         1,
		ReadTimeout:           10 * time.Second,
		WriteTimeout:          5 * time.Second,
		ContextTimeoutEnabled: true,
	}
	opts.Dialer = redialRefused(goredis.NewDialer(opts))
	return opts
}

const (
	refusedDials     = 5
	refusedDialPause = 100 * time.Millisecond
)

type dialFunc = func(ctx context.Context, network, addr string) (net.Conn, error)

// redialRefused dials again, for less than half a second, when the node refuses the connection: it answers at once, and
// a Redis that is starting listens shortly after. Any other failure is final.
func redialRefused(dial dialFunc) dialFunc {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		for attempt := 1; ; attempt++ {
			conn, err := dial(ctx, network, addr)
			if err == nil || attempt == refusedDials || !errors.Is(err, syscall.ECONNREFUSED) {
				return conn, err
			}
			select {
			case <-ctx.Done():
				return nil, err
			case <-time.After(refusedDialPause):
			}
		}
	}
}

// GetInfo executes INFO ALL and returns the raw response.
// Falls back to INFO (no section) if the server doesn't support section arguments.
func (c *Client) GetInfo(ctx context.Context) (string, error) {
	result, err := c.client.Info(ctx, "all").Result()
	if err != nil {
		// Fallback: some servers (e.g. miniredis) don't support INFO <section>.
		result, err = c.client.Info(ctx).Result()
		if err != nil {
			return "", fmt.Errorf("INFO on %s: %w", c.addr, err)
		}
	}
	return result, nil
}

// ReplicaLinkUp reports whether this node is a replica whose link to its primary is
// established (master_link_status:up in INFO replication). It returns false for a
// primary or for a replica that has not yet completed its initial sync. This is used
// to guard HA before recycling: a replica that has not synced cannot safely take over.
func (c *Client) ReplicaLinkUp(ctx context.Context) (bool, error) {
	result, err := c.client.Info(ctx, "replication").Result()
	if err != nil {
		// Fallback: some servers (e.g. miniredis) don't support INFO <section>.
		result, err = c.client.Info(ctx).Result()
		if err != nil {
			return false, fmt.Errorf("INFO replication on %s: %w", c.addr, err)
		}
	}
	for line := range strings.SplitSeq(result, "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), ":")
		if ok && key == "master_link_status" {
			return value == "up", nil
		}
	}
	return false, nil
}

// IsReplica reports whether this node currently runs as a replica (role:slave in INFO
// replication). During a rolling upgrade a drained primary can be automatically converted
// into a read-only replica of the node that absorbed its slots (Redis cluster replica
// migration); callers use this to detect that case before attempting a write such as
// FLUSHALL, which a read-only replica rejects.
func (c *Client) IsReplica(ctx context.Context) (bool, error) {
	result, err := c.client.Info(ctx, "replication").Result()
	if err != nil {
		// Fallback: some servers (e.g. miniredis) don't support INFO <section>.
		result, err = c.client.Info(ctx).Result()
		if err != nil {
			return false, fmt.Errorf("INFO replication on %s: %w", c.addr, err)
		}
	}
	for line := range strings.SplitSeq(result, "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), ":")
		if ok && key == "role" {
			return value == replicaRole, nil
		}
	}
	return false, nil
}

// Save executes a synchronous SAVE, persisting the current dataset to disk (RDB). It is
// used before recycling a drained node in a persistent cluster so the restarted pod
// reloads the up-to-date (e.g. flushed) dataset instead of a stale pre-reshard snapshot.
func (c *Client) Save(ctx context.Context) error {
	if err := c.client.Save(ctx).Err(); err != nil {
		return fmt.Errorf("SAVE on %s: %w", c.addr, err)
	}
	return nil
}

// ClusterInfo holds parsed CLUSTER INFO fields.
type ClusterInfo struct {
	State       string
	SlotsOK     int
	SlotsFail   int
	KnownNodes  int
	ClusterSize int
	raw         map[string]string
}

// Raw returns all parsed key-value pairs from CLUSTER INFO.
func (ci *ClusterInfo) Raw() map[string]string {
	return ci.raw
}

// GetClusterInfo executes CLUSTER INFO and returns the parsed result. It fails when one of the numeric
// fields Robin acts on is not a number (see parseClusterInfo).
func (c *Client) GetClusterInfo(ctx context.Context) (*ClusterInfo, error) {
	result, err := c.client.ClusterInfo(ctx).Result()
	if err != nil {
		return nil, fmt.Errorf("CLUSTER INFO on %s: %w", c.addr, err)
	}
	return parseClusterInfo(result, c.addr)
}

// parseClusterInfo parses the output of CLUSTER INFO of the node at addr. The numeric fields that
// health checks and operations decide on (cluster_slots_ok, cluster_slots_fail, cluster_known_nodes
// and cluster_size) must be numbers: a value that is not one is an error, because reading it as 0
// would make a malformed answer look like a cluster that is missing slots and could trigger a repair.
// Callers treat the error like an unreadable node. Fields that are not in the output keep their zero
// value, as before.
func parseClusterInfo(result, addr string) (*ClusterInfo, error) {
	info := &ClusterInfo{raw: make(map[string]string)}
	for line := range strings.SplitSeq(strings.TrimSpace(result), "\n") {
		line = strings.TrimSpace(line)
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		info.raw[key] = value

		var number *int
		switch key {
		case "cluster_state":
			info.State = value
		case "cluster_slots_ok":
			number = &info.SlotsOK
		case "cluster_slots_fail":
			number = &info.SlotsFail
		case "cluster_known_nodes":
			number = &info.KnownNodes
		case "cluster_size":
			number = &info.ClusterSize
		}
		if number == nil {
			continue
		}
		n, err := strconv.Atoi(value)
		if err != nil {
			return nil, fmt.Errorf("CLUSTER INFO on %s: %s is %q, not a number: %w", addr, key, value, err)
		}
		*number = n
	}
	return info, nil
}

// ClusterNode represents a single node from CLUSTER NODES output.
type ClusterNode struct {
	ID       string
	Addr     string
	IP       string
	Flags    string
	Primary  string
	PingSent int
	PongRecv int
	Epoch    int
	State    string
	Slots    string
}

// GetClusterNodes executes CLUSTER NODES and returns the parsed result.
func (c *Client) GetClusterNodes(ctx context.Context) ([]ClusterNode, error) {
	result, err := c.client.ClusterNodes(ctx).Result()
	if err != nil {
		return nil, fmt.Errorf("CLUSTER NODES on %s: %w", c.addr, err)
	}
	return withSelfAddress(parseClusterNodes(result, c.addr), c.addr), nil
}

// withSelfAddress replaces the address the "myself" entry lists with the one the client dialled.
// A node restarted from its nodes.conf with a different IP (a pod recreated on its PVC) keeps
// listing its old address for itself until a MEET reaches it, and one that never learned its IP
// lists none, while its peers show the right one. Callers match entries against live pod IPs, so
// the stale address would make them take a live node for a ghost. It does nothing when the client
// was given a hostname.
func withSelfAddress(nodes []ClusterNode, dialed string) []ClusterNode {
	host, _, err := net.SplitHostPort(dialed)
	if err != nil || net.ParseIP(host) == nil {
		return nodes
	}
	for i := range nodes {
		if !strings.Contains(nodes[i].Flags, "myself") {
			continue
		}
		suffix := ""
		if idx := strings.LastIndex(nodes[i].Addr, ":"); idx >= 0 {
			suffix = nodes[i].Addr[idx:]
		}
		nodes[i].IP = host
		nodes[i].Addr = host + suffix
	}
	return nodes
}

// ParseClusterNodesOutput parses the raw text output of CLUSTER NODES into a slice of ClusterNode.
func ParseClusterNodesOutput(output string) []ClusterNode {
	return parseClusterNodes(output, "")
}

// parseClusterNodes is ParseClusterNodesOutput for the output of the node at source ("" when it is not
// known), which a warning names. The ping, pong and epoch fields are informational: a value that is
// not a number is logged and read as 0, and the node is kept.
func parseClusterNodes(output, source string) []ClusterNode {
	var nodes []ClusterNode
	for line := range strings.SplitSeq(strings.TrimSpace(output), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Fields(line)
		if len(parts) < 8 {
			continue
		}

		// addr format is ip:port@cport or ip:port
		addr := parts[1]
		ip := addr
		if before, _, ok := strings.Cut(addr, ":"); ok {
			ip = before
		}

		pingSent := informationalNumber(parts[4], "ping-sent", parts[0], source)
		pongRecv := informationalNumber(parts[5], "pong-recv", parts[0], source)
		epoch := informationalNumber(parts[6], "config-epoch", parts[0], source)

		slots := ""
		if len(parts) > 8 {
			slots = strings.Join(parts[8:], " ")
		}

		nodes = append(nodes, ClusterNode{
			ID:       parts[0],
			Addr:     addr,
			IP:       ip,
			Flags:    parts[2],
			Primary:  parts[3],
			PingSent: pingSent,
			PongRecv: pongRecv,
			Epoch:    epoch,
			State:    parts[7],
			Slots:    slots,
		})
	}
	return nodes
}

// informationalNumber reads a numeric field of a CLUSTER NODES line that nothing decides on. A value
// that is not a number is logged, with the field, the value, the node and where it was read from, and
// read as 0, so that a malformed line is visible without dropping the node.
func informationalNumber(raw, field, nodeID, source string) int {
	n, err := strconv.Atoi(raw)
	if err != nil {
		slog.Default().Warn("Ignoring a field of CLUSTER NODES that is not a number",
			"component", "redis-client", "field", field, "value", raw, "nodeID", nodeID, "source", source)
		return 0
	}
	return n
}

// ConnectOption adjusts how CheckConnection and Node.Init retry.
type ConnectOption func(*connectOptions)

type connectOptions struct {
	giveUp func(context.Context) error
}

// GiveUpWhen makes the retries stop as soon as check returns an error, which is then reported with the last error of
// the connection. It is evaluated after every failed attempt, before waiting for the next one, so a node that is
// known not to answer again at its address (its pod is being deleted, or was replaced) does not cost the whole retry
// budget, which is minutes (redkey-robin#138). check returns nil to keep retrying.
func GiveUpWhen(check func(context.Context) error) ConnectOption {
	return func(o *connectOptions) { o.giveUp = check }
}

// CheckConnection pings Redis with retry and backoff.
func (c *Client) CheckConnection(ctx context.Context, maxRetries int, backoff time.Duration, opts ...ConnectOption) error {
	var options connectOptions
	for _, opt := range opts {
		opt(&options)
	}
	var lastErr error
	for i := range maxRetries {
		if err := c.client.Ping(ctx).Err(); err == nil {
			return nil
		} else {
			lastErr = err
		}
		if options.giveUp != nil {
			if reason := options.giveUp(ctx); reason != nil {
				return fmt.Errorf("gave up connecting to %s after %d of %d attempts: %w (last attempt: %w)",
					c.addr, i+1, maxRetries, reason, lastErr)
			}
		}
		if i < maxRetries-1 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
		}
	}
	return fmt.Errorf("failed to connect to %s after %d retries: %w", c.addr, maxRetries, lastErr)
}

// Close closes the Redis client connection.
func (c *Client) Close() error {
	return c.client.Close()
}

// Addr returns the address of the Redis node.
func (c *Client) Addr() string {
	return c.addr
}

// Password returns the configured password (may be empty).
func (c *Client) Password() string {
	return c.password
}

// ClusterMyID executes CLUSTER MYID and returns the node's unique cluster ID.
func (c *Client) ClusterMyID(ctx context.Context) (string, error) {
	result, err := c.client.Do(ctx, "CLUSTER", "MYID").Text()
	if err != nil {
		return "", fmt.Errorf("CLUSTER MYID on %s: %w", c.addr, err)
	}
	return strings.TrimSpace(result), nil
}

// ClusterMeet sends CLUSTER MEET to introduce a node to the cluster.
func (c *Client) ClusterMeet(ctx context.Context, ip string, port int) error {
	err := c.client.ClusterMeet(ctx, ip, fmt.Sprintf("%d", port)).Err()
	if err != nil {
		return fmt.Errorf("CLUSTER MEET %s:%d on %s: %w", ip, port, c.addr, err)
	}
	return nil
}

// ClusterAddSlots assigns slots to the current node.
func (c *Client) ClusterAddSlots(ctx context.Context, slots ...int) error {
	err := c.client.ClusterAddSlots(ctx, slots...).Err()
	if err != nil {
		return fmt.Errorf("CLUSTER ADDSLOTS on %s: %w", c.addr, err)
	}
	return nil
}

// ClusterReplicate makes the current node a replica of the given primary node ID.
func (c *Client) ClusterReplicate(ctx context.Context, primaryID string) error {
	err := c.client.ClusterReplicate(ctx, primaryID).Err()
	if err != nil {
		return fmt.Errorf("CLUSTER REPLICATE %s on %s: %w", primaryID, c.addr, err)
	}
	return nil
}

// ClusterReset resets the cluster node. If hard is true, performs a HARD reset.
func (c *Client) ClusterReset(ctx context.Context, hard bool) error {
	mode := "SOFT"
	if hard {
		mode = "HARD"
	}
	err := c.client.Do(ctx, "CLUSTER", "RESET", mode).Err()
	if err != nil {
		return fmt.Errorf("CLUSTER RESET %s on %s: %w", mode, c.addr, err)
	}
	return nil
}

// ClusterFailoverTakeover force-promotes this replica to a primary without coordinating with its
// master (CLUSTER FAILOVER TAKEOVER). Unlike a normal failover it ignores the master's reachability
// and the replica validity factor, so it can promote a replica whose master is dead and whose
// automatic failover is stuck. It bumps the config epoch and claims the master's slots.
func (c *Client) ClusterFailoverTakeover(ctx context.Context) error {
	err := c.client.Do(ctx, "CLUSTER", "FAILOVER", "TAKEOVER").Err()
	if err != nil {
		return fmt.Errorf("CLUSTER FAILOVER TAKEOVER on %s: %w", c.addr, err)
	}
	return nil
}

// IsUnknownNode reports whether err is the reply of CLUSTER FORGET to a node ID that the peer does not know: it has
// already forgotten it, which is what was asked for.
func IsUnknownNode(err error) bool {
	return err != nil && strings.Contains(err.Error(), "Unknown node")
}

// IsForgetMyMaster reports whether err is the refusal of CLUSTER FORGET by a replica of the node to forget: a node
// cannot forget its own master.
func IsForgetMyMaster(err error) bool {
	return err != nil && strings.Contains(err.Error(), "forget my master")
}

// ClusterForget removes a node from the cluster's node table.
func (c *Client) ClusterForget(ctx context.Context, nodeID string) error {
	err := c.client.ClusterForget(ctx, nodeID).Err()
	if err != nil {
		return fmt.Errorf("CLUSTER FORGET %s on %s: %w", nodeID, c.addr, err)
	}
	return nil
}

// ClusterSetSlotStable marks a slot as stable, clearing any importing/migrating state.
func (c *Client) ClusterSetSlotStable(ctx context.Context, slot int) error {
	err := c.client.Do(ctx, "CLUSTER", "SETSLOT", fmt.Sprintf("%d", slot), "STABLE").Err()
	if err != nil {
		return fmt.Errorf("CLUSTER SETSLOT %d STABLE on %s: %w", slot, c.addr, err)
	}
	return nil
}

// ClusterSetSlotNode assigns a slot to the given node, forcing configuration agreement.
func (c *Client) ClusterSetSlotNode(ctx context.Context, slot int, nodeID string) error {
	err := c.client.Do(ctx, "CLUSTER", "SETSLOT", fmt.Sprintf("%d", slot), "NODE", nodeID).Err()
	if err != nil {
		return fmt.Errorf("CLUSTER SETSLOT %d NODE %s on %s: %w", slot, nodeID, c.addr, err)
	}
	return nil
}

// ShutdownSave instructs the node to persist its dataset and shut down cleanly.
// Redis closes the connection as part of SHUTDOWN, so the "connection closed" /
// EOF responses returned by go-redis are treated as success. The command is sent once: go-redis retries a command whose
// connection ended in EOF, and the retry finds the port of the node that did shut down closed and fails with
// "connection refused" (redkey-robin#150).
func (c *Client) ShutdownSave(ctx context.Context) error {
	opts := *c.client.Options()
	opts.MaxRetries = -1
	once := goredis.NewClient(&opts)
	defer func() { _ = once.Close() }()
	err := once.Do(ctx, "SHUTDOWN", "SAVE").Err()
	if err == nil || isShutdownConnError(err) {
		return nil
	}
	return fmt.Errorf("SHUTDOWN SAVE on %s: %w", c.addr, err)
}

// isShutdownConnError reports whether the error returned by a SHUTDOWN command is the
// expected connection teardown rather than a genuine failure.
func isShutdownConnError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "EOF") ||
		strings.Contains(msg, "connection closed") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "use of closed network connection")
}

// HasInFlightSlots reports whether any of the given nodes currently has slots in a
// migrating ("[<slot>->-<id>]") or importing ("[<slot>-<-<id>]") state. A rebalance is
// only considered complete once no node reports in-flight slots.
func HasInFlightSlots(nodes []ClusterNode) bool {
	for _, n := range nodes {
		if strings.Contains(n.Slots, "[") {
			return true
		}
	}
	return false
}

// TotalClusterSlots is the fixed number of hash slots in a Redis cluster.
const TotalClusterSlots = 16384

// SlotsFullyCovered reports whether the given nodes' masters collectively own every one
// of the 16384 hash slots. In-flight (migrating/importing) slot tokens such as
// "[<slot>->-<id>]" are ignored, since those describe a transfer in progress rather than
// stable ownership. A gap in coverage (for example after an ephemeral primary is deleted
// and rejoins empty with a new ID) makes redis-cli refuse to rebalance, so this check is
// used to decide whether a cluster fix is required before rebalancing.
func SlotsFullyCovered(nodes []ClusterNode) bool {
	covered := make([]bool, TotalClusterSlots)
	for _, n := range nodes {
		if !strings.Contains(n.Flags, "master") {
			continue
		}
		for _, token := range strings.Fields(n.Slots) {
			// Skip in-flight migration/importing tokens ("[...]"); only stable
			// ownership entries count toward coverage.
			if strings.HasPrefix(token, "[") {
				continue
			}
			ranges, err := ParseSlotRanges(token)
			if err != nil {
				continue
			}
			for _, r := range ranges {
				for s := r.Start; s <= r.End && s < TotalClusterSlots; s++ {
					if s >= 0 {
						covered[s] = true
					}
				}
			}
		}
	}
	for _, c := range covered {
		if !c {
			return false
		}
	}
	return true
}
