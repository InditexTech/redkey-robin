// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/panics"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// newPanickingReconciler returns a Reconciler whose every cycle panics for real: its cluster reconciler has no
// Kubernetes client, so reading the owner dereferences a nil pointer.
func newPanickingReconciler(logs io.Writer) *Reconciler {
	return &Reconciler{
		clusterReconciler: &ClusterReconciler{},
		interval:          5 * time.Millisecond,
		intervalOnError:   5 * time.Millisecond,
		intervalOnWait:    5 * time.Millisecond,
		logger:            slog.New(slog.NewTextHandler(logs, nil)),
	}
}

func TestReconcileProtectedTurnsAPanicIntoAFailedCycle(t *testing.T) {
	var logs bytes.Buffer
	r := newPanickingReconciler(&logs)
	before := panics.Count(panics.ReconcileCycle)

	schedule, onError := r.reconcileProtected(context.Background())

	if !onError || schedule != reconcileAfterInterval {
		t.Errorf("got schedule %v and onError %v, want a failed cycle that waits the error interval", schedule, onError)
	}
	if got := panics.Count(panics.ReconcileCycle) - before; got != 1 {
		t.Errorf("the panics counter grew by %v, want 1", got)
	}
	out := logs.String()
	for _, want := range []string{"level=ERROR", "Recovered from a panic", "component=reconcile-cycle", "nil pointer", "getOwner"} {
		if !strings.Contains(out, want) {
			t.Errorf("the log does not say %q:\n%s", want, out)
		}
	}
}

// A loop whose every cycle panics keeps cycling, the process stays up, and what serves /metrics in the same
// process keeps answering, with the panics counted.
func TestReconcileLoopSurvivesPanicsAndTheMetricsKeepServing(t *testing.T) {
	reg := prometheus.NewRegistry()
	if err := panics.Register(reg); err != nil {
		t.Fatal(err)
	}
	metricsServer := httptest.NewServer(promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	defer metricsServer.Close()

	r := newPanickingReconciler(io.Discard)
	before := panics.Count(panics.ReconcileCycle)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Start(ctx) }()

	deadline := time.Now().Add(10 * time.Second)
	for panics.Count(panics.ReconcileCycle)-before < 3 {
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("the loop recovered %v panics in 10 s, want it to keep cycling",
				panics.Count(panics.ReconcileCycle)-before)
		}
		time.Sleep(5 * time.Millisecond)
	}

	resp, err := http.Get(metricsServer.URL)
	if err != nil {
		t.Fatalf("the metrics did not answer while the loop was panicking: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `redkey_robin_panics_total{component="reconcile-cycle"}`) {
		t.Errorf("metrics answered %d without the panics counter:\n%s", resp.StatusCode, body)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Start returned %v, want nil when the context is cancelled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the loop did not stop when the context was cancelled")
	}
}

// panickingPeers returns a client factory that panics for one address and serves the rest with a real client.
func panickingPeers(addr string) RedisClientFactory {
	return func(a, password string) *redis.Client {
		if a == addr {
			panic("peer broke")
		}
		return redis.NewClient(a, password)
	}
}

const brokenPeer = "10.255.255.1:6379"

func newHealthReconcilerWith(factory RedisClientFactory, logs io.Writer) *HealthReconciler {
	return NewHealthReconciler(nil, factory, config.NewRuntimeConfig(), slog.New(slog.NewTextHandler(logs, nil)))
}

// A panic while talking to one peer fails that peer alone: the others are served and the call returns.
func TestForgetFromAllPeersContainsAPanicInOnePeer(t *testing.T) {
	healthy := startStubNode(t, seedNodeID)
	var logs bytes.Buffer
	hr := newHealthReconcilerWith(panickingPeers(brokenPeer), &logs)
	before := panics.Count(panics.MembershipForget)

	followers := hr.forgetFromAllPeers(context.Background(),
		[]health.Node{{Name: "broken", Addr: brokenPeer}, {Name: "healthy", Addr: healthy.addr()}}, "", victimNodeID)

	if len(followers) != 0 {
		t.Errorf("followers = %v, want none", followers)
	}
	if got := healthy.forgotten(); len(got) != 1 || got[0] != victimNodeID {
		t.Errorf("the healthy peer got the forgets %v, want one for %s", got, victimNodeID)
	}
	if got := panics.Count(panics.MembershipForget) - before; got != 1 {
		t.Errorf("the panics counter grew by %v, want 1", got)
	}
	if !strings.Contains(logs.String(), "component=membership-forget") {
		t.Errorf("the panic was not logged with its component:\n%s", logs.String())
	}
}

func TestMeetFromAllPeersContainsAPanicInOnePeer(t *testing.T) {
	healthy := startStubNode(t, seedNodeID)
	hr := newHealthReconcilerWith(panickingPeers(brokenPeer), io.Discard)
	before := panics.Count(panics.MembershipMeet)
	clusterIPs := map[string]struct{}{"10.255.255.1": {}, "127.0.0.1": {}}

	hr.meetFromAllPeers(context.Background(),
		[]health.Node{{Name: "broken", Addr: brokenPeer}, {Name: "healthy", Addr: healthy.addr()}}, clusterIPs, "", "10.9.9.9")

	if !healthy.received("CLUSTER MEET") {
		t.Error("the healthy peer was not asked to meet the node")
	}
	if got := panics.Count(panics.MembershipMeet) - before; got != 1 {
		t.Errorf("the panics counter grew by %v, want 1", got)
	}
}

// A node whose view cannot be read is left with no view and an error, as when it does not answer, and the others
// are read.
func TestReadNodeViewsContainsAPanicInOnePeer(t *testing.T) {
	healthy := startStubNode(t, otherNodeID)
	healthy.nodes = fmt.Sprintf("%s %s@1%d myself,master - 0 0 1 connected 0-16383\n", otherNodeID, healthy.addr(), healthy.port())
	hr := newHealthReconcilerWith(panickingPeers(brokenPeer), io.Discard)
	before := panics.Count(panics.MembershipViews)
	nodes := []health.Node{
		{Name: "seed", Addr: "127.0.0.1:1"}, {Name: "broken", Addr: brokenPeer}, {Name: "healthy", Addr: healthy.addr()},
	}

	views, errs := hr.readNodeViews(context.Background(), nodes, "")

	if views[1] != nil || errs[1] == nil {
		t.Errorf("the node that panicked has the view %v and the error %v, want no view and an error", views[1], errs[1])
	}
	if len(views[2]) == 0 || errs[2] != nil {
		t.Errorf("the view of the healthy node was not read: %v, %v", views[2], errs[2])
	}
	if got := panics.Count(panics.MembershipViews) - before; got != 1 {
		t.Errorf("the panics counter grew by %v, want 1", got)
	}
}

// A node that panics while the failover is turned back on does not keep the others from being asked, and every node
// that the report lists as alive is asked, primaries included (a replica that the attach of a scale-down pointed with
// the failover off and a failover promoted is one, redkey-robin#231), but not a failing one.
func TestReleaseFailoverContainsAPanicInOnePeer(t *testing.T) {
	healthy := startStubNode(t, seedNodeID)
	primary := startStubNode(t, otherNodeID)
	var (
		mu    sync.Mutex
		asked []string
	)
	factory := func(addr, password string) *redis.Client {
		mu.Lock()
		asked = append(asked, addr)
		mu.Unlock()
		if addr == brokenPeer {
			panic("peer broke")
		}
		return redis.NewClient(addr, password)
	}
	hr := newHealthReconcilerWith(factory, io.Discard)
	before := panics.Count(panics.ReplicaFailoverRelease)
	report := &health.Report{ClusterNodes: []redis.ClusterNode{
		{ID: "broken", IP: "10.255.255.1", Flags: "slave"},
		{ID: "healthy", IP: "127.0.0.1", Flags: "slave"},
		{ID: "primary", IP: "127.0.0.1", Flags: "master,nofailover"},
		{ID: "failing", IP: "10.255.255.2", Flags: "slave,fail"},
	}}

	hr.releaseFailover(context.Background(), []health.Node{
		{Name: "broken", Addr: brokenPeer}, {Name: "healthy", Addr: healthy.addr()},
		{Name: "primary", Addr: primary.addr()}, {Name: "failing", Addr: "10.255.255.2:6379"},
	}, "", report)

	want := []string{brokenPeer, healthy.addr(), primary.addr()}
	slices.Sort(want)
	slices.Sort(asked)
	if !slices.Equal(asked, want) {
		t.Errorf("asked %v, want the nodes that are alive, primaries included: %v", asked, want)
	}
	if !healthy.received("CONFIG GET") || !primary.received("CONFIG GET") {
		t.Error("a live node was not asked for its failover setting")
	}
	if got := panics.Count(panics.ReplicaFailoverRelease) - before; got != 1 {
		t.Errorf("the panics counter grew by %v, want 1", got)
	}
}
