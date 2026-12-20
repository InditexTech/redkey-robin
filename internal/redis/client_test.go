// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

// A Redis whose event loop is blocked accepts connections and never answers. The deadline of the context bounds a
// call to it, not the client's ReadTimeout and its retries (redkey-robin#146).
func TestClientHonoursTheDeadlineOfTheContext(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
		}
	}()

	c := NewClient(ln.Addr().String(), "")
	defer func() { _ = c.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := c.GetClusterNodes(ctx); err == nil {
		t.Fatal("expected an error from a server that does not answer")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("the call took %s, the deadline of its context was 300ms", took)
	}
}

func TestCheckConnection_Success(t *testing.T) {
	mr := miniredis.RunT(t)

	c := NewClient(mr.Addr(), "")
	defer func() { _ = c.Close() }()

	err := c.CheckConnection(context.Background(), 3, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
}

func TestCheckConnection_FailsAfterRetries(t *testing.T) {
	// Connect to a non-existent address.
	c := NewClient("127.0.0.1:1", "")
	c.client.Options().MaxRetries = 0 // Disable go-redis internal retries for speed.
	defer func() { _ = c.Close() }()

	start := time.Now()
	err := c.CheckConnection(context.Background(), 3, 50*time.Millisecond)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected error for unreachable address")
	}
	// Should have waited at least 2 backoff periods (between retries 1-2 and 2-3).
	if elapsed < 100*time.Millisecond {
		t.Fatalf("expected at least 100ms for 3 retries with 50ms backoff, got %v", elapsed)
	}
}

func TestCheckConnection_RespectsContextCancellation(t *testing.T) {
	// Connect to a non-existent address so retries will fail.
	c := NewClient("127.0.0.1:1", "")
	c.client.Options().MaxRetries = 0
	defer func() { _ = c.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	// Cancel after a short delay — should abort before all retries complete.
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	err := c.CheckConnection(ctx, 10, 100*time.Millisecond)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected error when context is cancelled")
	}
	// Should have returned much sooner than 10*100ms = 1s.
	if elapsed > 500*time.Millisecond {
		t.Fatalf("expected early exit on context cancel, took %v", elapsed)
	}
}

func TestCheckConnection_SucceedsOnRetry(t *testing.T) {
	mr := miniredis.RunT(t)
	addr := mr.Addr()

	// Close the server, then restart after a short delay.
	mr.Close()

	c := NewClient(addr, "")
	c.client.Options().MaxRetries = 0
	defer func() { _ = c.Close() }()

	// Restart miniredis after 80ms so a later retry succeeds.
	go func() {
		time.Sleep(80 * time.Millisecond)
		_ = mr.Restart()
	}()

	err := c.CheckConnection(context.Background(), 5, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("expected success after server restart, got %v", err)
	}
}

func TestGetInfo_FailsOnClosedServer(t *testing.T) {
	mr := miniredis.RunT(t)
	c := NewClient(mr.Addr(), "")
	defer func() { _ = c.Close() }()

	mr.Close()

	_, err := c.GetInfo(context.Background())
	if err == nil {
		t.Fatal("expected error when server is closed")
	}
}

func TestAddr(t *testing.T) {
	c := NewClient("10.0.0.1:6379", "")
	defer func() { _ = c.Close() }()

	if c.Addr() != "10.0.0.1:6379" {
		t.Fatalf("expected '10.0.0.1:6379', got %q", c.Addr())
	}
}

func TestPassword(t *testing.T) {
	c := NewClient("10.0.0.1:6379", "secret")
	defer func() { _ = c.Close() }()

	if c.Password() != "secret" {
		t.Fatalf("expected 'secret', got %q", c.Password())
	}
}

func TestPassword_Empty(t *testing.T) {
	c := NewClient("10.0.0.1:6379", "")
	defer func() { _ = c.Close() }()

	if c.Password() != "" {
		t.Fatalf("expected empty, got %q", c.Password())
	}
}

func TestClose(t *testing.T) {
	mr := miniredis.RunT(t)
	c := NewClient(mr.Addr(), "")

	// Should succeed
	err := c.Close()
	if err != nil {
		t.Fatalf("unexpected error on Close: %v", err)
	}

	// After close, operations should fail
	_, err = c.GetInfo(context.Background())
	if err == nil {
		t.Fatal("expected error after closing client")
	}
}

func TestGetClusterInfo_FailsOnNonCluster(t *testing.T) {
	// miniredis doesn't support CLUSTER INFO, so it should return an error
	mr := miniredis.RunT(t)
	c := NewClient(mr.Addr(), "")
	defer func() { _ = c.Close() }()

	_, err := c.GetClusterInfo(context.Background())
	if err == nil {
		t.Fatal("expected error from miniredis which doesn't support cluster commands")
	}
}

func TestGetClusterNodes_ReturnsEmptyOnStandalone(t *testing.T) {
	// miniredis supports CLUSTER NODES but returns empty for standalone
	mr := miniredis.RunT(t)
	c := NewClient(mr.Addr(), "")
	defer func() { _ = c.Close() }()

	nodes, err := c.GetClusterNodes(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Standalone returns empty node list
	if len(nodes) > 1 {
		t.Fatalf("expected 0 or 1 nodes from standalone, got %d", len(nodes))
	}
}

func TestClusterMyID_FailsOnNonCluster(t *testing.T) {
	mr := miniredis.RunT(t)
	c := NewClient(mr.Addr(), "")
	defer func() { _ = c.Close() }()

	_, err := c.ClusterMyID(context.Background())
	if err == nil {
		t.Fatal("expected error from miniredis which doesn't support cluster commands")
	}
}

func TestClusterMeet_FailsOnNonCluster(t *testing.T) {
	mr := miniredis.RunT(t)
	c := NewClient(mr.Addr(), "")
	defer func() { _ = c.Close() }()

	err := c.ClusterMeet(context.Background(), "10.0.0.1", 6379)
	if err == nil {
		t.Fatal("expected error from miniredis which doesn't support cluster commands")
	}
}

func TestClusterAddSlots_FailsOnNonCluster(t *testing.T) {
	mr := miniredis.RunT(t)
	c := NewClient(mr.Addr(), "")
	defer func() { _ = c.Close() }()

	err := c.ClusterAddSlots(context.Background(), 0, 1, 2)
	if err == nil {
		t.Fatal("expected error from miniredis which doesn't support cluster commands")
	}
}

func TestClusterReplicate_FailsOnNonCluster(t *testing.T) {
	mr := miniredis.RunT(t)
	c := NewClient(mr.Addr(), "")
	defer func() { _ = c.Close() }()

	err := c.ClusterReplicate(context.Background(), "some-node-id")
	if err == nil {
		t.Fatal("expected error from miniredis which doesn't support cluster commands")
	}
}

func TestClusterReset_FailsOnNonCluster(t *testing.T) {
	mr := miniredis.RunT(t)
	c := NewClient(mr.Addr(), "")
	defer func() { _ = c.Close() }()

	err := c.ClusterReset(context.Background(), false)
	if err == nil {
		t.Fatal("expected error from miniredis which doesn't support cluster commands")
	}
}

func TestClusterForget_FailsOnNonCluster(t *testing.T) {
	mr := miniredis.RunT(t)
	c := NewClient(mr.Addr(), "")
	defer func() { _ = c.Close() }()

	err := c.ClusterForget(context.Background(), "some-node-id")
	if err == nil {
		t.Fatal("expected error from miniredis which doesn't support cluster commands")
	}
}

func TestGetInfo_Success(t *testing.T) {
	mr := miniredis.RunT(t)
	c := NewClient(mr.Addr(), "")
	defer func() { _ = c.Close() }()

	info, err := c.GetInfo(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if info == "" {
		t.Fatal("expected non-empty INFO response")
	}
}

func TestClusterSetSlotStable_FailsOnNonCluster(t *testing.T) {
	mr := miniredis.RunT(t)
	c := NewClient(mr.Addr(), "")
	defer func() { _ = c.Close() }()

	err := c.ClusterSetSlotStable(context.Background(), 100)
	if err == nil {
		t.Fatal("expected error from miniredis which doesn't support cluster commands")
	}
}

func TestClusterSetSlotStable_FailsOnClosedServer(t *testing.T) {
	mr := miniredis.RunT(t)
	c := NewClient(mr.Addr(), "")
	defer func() { _ = c.Close() }()

	mr.Close()

	err := c.ClusterSetSlotStable(context.Background(), 0)
	if err == nil {
		t.Fatal("expected error when server is closed")
	}
}

func TestWithSelfAddress(t *testing.T) {
	output := "aaa 10.244.0.1:6379@16379 myself,master - 0 0 1 connected 0-5460\n" +
		"bbb 10.244.0.2:6379@16379 master - 0 1716710000000 2 connected 5461-10922\n" +
		"ccc :6379@16379 myself,slave aaa 0 0 1 connected\n"

	t.Run("stale or empty address of myself is replaced by the dialled one", func(t *testing.T) {
		nodes := withSelfAddress(ParseClusterNodesOutput(output), "10.244.0.9:6379")
		if nodes[0].IP != "10.244.0.9" || nodes[0].Addr != "10.244.0.9:6379@16379" {
			t.Errorf("stale myself = %s %s, want the dialled address", nodes[0].IP, nodes[0].Addr)
		}
		if nodes[2].IP != "10.244.0.9" || nodes[2].Addr != "10.244.0.9:6379@16379" {
			t.Errorf("empty myself = %q %q, want the dialled address", nodes[2].IP, nodes[2].Addr)
		}
	})
	t.Run("peers are untouched", func(t *testing.T) {
		nodes := withSelfAddress(ParseClusterNodesOutput(output), "10.244.0.9:6379")
		if nodes[1].IP != "10.244.0.2" || nodes[1].Addr != "10.244.0.2:6379@16379" {
			t.Errorf("peer = %s %s, want it unchanged", nodes[1].IP, nodes[1].Addr)
		}
	})
	t.Run("a hostname is left as listed", func(t *testing.T) {
		nodes := withSelfAddress(ParseClusterNodesOutput(output), "redis-0.redis:6379")
		if nodes[0].IP != "10.244.0.1" {
			t.Errorf("myself = %s, want it unchanged", nodes[0].IP)
		}
	})
}

func TestParseClusterNodesOutput_ExtractsIP(t *testing.T) {
	tests := []struct {
		name      string
		line      string
		wantIP    string
		wantAddr  string
		wantSlots string
	}{
		{
			name:      "normal address with cport",
			line:      "abc123 10.244.0.45:6379@16379 master - 0 1716710000000 1 connected 0-5460",
			wantIP:    "10.244.0.45",
			wantAddr:  "10.244.0.45:6379@16379",
			wantSlots: "0-5460",
		},
		{
			name:      "address without cport",
			line:      "abc123 10.244.0.45:6379 master - 0 1716710000000 1 connected 0-5460",
			wantIP:    "10.244.0.45",
			wantAddr:  "10.244.0.45:6379",
			wantSlots: "0-5460",
		},
		{
			name:      "empty IP with cport",
			line:      "abc123 :6379@16379 master - 0 1716710000000 1 connected 0-5460",
			wantIP:    "",
			wantAddr:  ":6379@16379",
			wantSlots: "0-5460",
		},
		{
			name:      "empty IP without cport",
			line:      "abc123 :6379 master - 0 1716710000000 1 connected",
			wantIP:    "",
			wantAddr:  ":6379",
			wantSlots: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodes := ParseClusterNodesOutput(tt.line)
			if len(nodes) != 1 {
				t.Fatalf("expected 1 node, got %d", len(nodes))
			}
			if nodes[0].IP != tt.wantIP {
				t.Errorf("IP = %q, want %q", nodes[0].IP, tt.wantIP)
			}
			if nodes[0].Addr != tt.wantAddr {
				t.Errorf("Addr = %q, want %q", nodes[0].Addr, tt.wantAddr)
			}
			if nodes[0].Slots != tt.wantSlots {
				t.Errorf("Slots = %q, want %q", nodes[0].Slots, tt.wantSlots)
			}
		})
	}
}

const wellFormedClusterInfo = "cluster_state:ok\r\ncluster_slots_assigned:16384\r\ncluster_slots_ok:16384\r\n" +
	"cluster_slots_pfail:0\r\ncluster_slots_fail:0\r\ncluster_known_nodes:6\r\ncluster_size:3\r\n" +
	"cluster_current_epoch:6\r\ncluster_stats_messages_sent:1234\r\n"

func TestParseClusterInfo_WellFormed(t *testing.T) {
	info, err := parseClusterInfo(wellFormedClusterInfo, "10.0.0.1:6379")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if info.State != "ok" || info.SlotsOK != 16384 || info.SlotsFail != 0 || info.KnownNodes != 6 || info.ClusterSize != 3 {
		t.Errorf("parsed %+v, want state ok, 16384 slots ok, 0 failed, 6 nodes, size 3", info)
	}
	if info.Raw()["cluster_current_epoch"] != "6" {
		t.Errorf("the raw fields lost cluster_current_epoch: %v", info.Raw())
	}
}

// A value that is not a number is an error for the fields Robin decides on: read as 0 it would make a
// malformed answer look like a cluster that is missing slots.
func TestParseClusterInfo_FailsOnANonNumericField(t *testing.T) {
	for _, field := range []string{"cluster_slots_ok", "cluster_slots_fail", "cluster_known_nodes", "cluster_size"} {
		t.Run(field, func(t *testing.T) {
			output := strings.Replace(wellFormedClusterInfo, field+":", field+":x", 1)

			info, err := parseClusterInfo(output, "10.0.0.1:6379")

			if err == nil || info != nil {
				t.Fatalf("got %+v and %v, want an error and no result", info, err)
			}
			for _, want := range []string{"10.0.0.1:6379", field, `"x`} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not say %q", err, want)
				}
			}
		})
	}
}

// What Robin does not decide on is not validated, as before.
func TestParseClusterInfo_IgnoresFieldsItDoesNotDecideOn(t *testing.T) {
	output := strings.Replace(wellFormedClusterInfo, "cluster_stats_messages_sent:1234", "cluster_stats_messages_sent:many", 1)

	info, err := parseClusterInfo(output, "10.0.0.1:6379")
	if err != nil || info.SlotsOK != 16384 {
		t.Fatalf("got %+v and %v, want the cluster read as before", info, err)
	}
}

// captureWarnings returns what the default logger writes while the test runs.
func captureWarnings(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &buf
}

func TestParseClusterNodes_WarnsAboutANonNumericField(t *testing.T) {
	logs := captureWarnings(t)
	output := "aaa 10.0.0.1:6379@16379 myself,master - 0 0 1 connected 0-5460\n" +
		"bbb 10.0.0.2:6379@16379 master - x 1716710000000 y connected 5461-10922\n"

	nodes := parseClusterNodes(output, "10.0.0.1:6379")

	if len(nodes) != 2 || nodes[1].ID != "bbb" || nodes[1].PingSent != 0 || nodes[1].PongRecv != 1716710000000 || nodes[1].Epoch != 0 {
		t.Fatalf("nodes = %+v, want both kept, the fields that are not numbers read as 0 and the others untouched", nodes)
	}
	out := logs.String()
	for _, want := range []string{"level=WARN", "field=ping-sent", "value=x", "field=config-epoch", "value=y",
		"nodeID=bbb", "source=10.0.0.1:6379"} {
		if !strings.Contains(out, want) {
			t.Errorf("the warnings do not say %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "pong-recv") {
		t.Errorf("a field that is a number was reported:\n%s", out)
	}
}

func TestParseClusterNodes_WellFormedOutputLogsNothing(t *testing.T) {
	logs := captureWarnings(t)

	nodes := ParseClusterNodesOutput("aaa 10.0.0.1:6379@16379 master - 5 1716710000000 3 connected 0-5460\n")

	if len(nodes) != 1 || nodes[0].PingSent != 5 || nodes[0].Epoch != 3 {
		t.Fatalf("nodes = %+v, want the numbers read as before", nodes)
	}
	if logs.Len() != 0 {
		t.Errorf("well-formed output logged: %s", logs.String())
	}
}

func TestCheckConnection_GivesUpAtOnceWhenToldTo(t *testing.T) {
	c := NewClient("127.0.0.1:1", "")
	c.client.Options().MaxRetries = 0
	defer func() { _ = c.Close() }()

	checks := 0
	start := time.Now()
	err := c.CheckConnection(context.Background(), 10, 30*time.Second, GiveUpWhen(func(context.Context) error {
		checks++
		return errors.New("the pod is gone")
	}))
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected an error")
	}
	if checks != 1 || elapsed > 2*time.Second {
		t.Errorf("checked %d times in %v, want one check and no wait for the 30 s backoff", checks, elapsed)
	}
	for _, want := range []string{"gave up", "1 of 10 attempts", "the pod is gone", "127.0.0.1:1"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not say %q", err, want)
		}
	}
}

func TestCheckConnection_KeepsRetryingWhileTheGiveUpCheckAllows(t *testing.T) {
	c := NewClient("127.0.0.1:1", "")
	c.client.Options().MaxRetries = 0
	defer func() { _ = c.Close() }()

	checks := 0
	err := c.CheckConnection(context.Background(), 3, 10*time.Millisecond, GiveUpWhen(func(context.Context) error {
		checks++
		return nil
	}))

	if err == nil || !strings.Contains(err.Error(), "failed to connect to 127.0.0.1:1 after 3 retries") {
		t.Errorf("error %v, want the usual failure after the retries", err)
	}
	if checks != 3 {
		t.Errorf("checked %d times, want once after each of the 3 failed attempts", checks)
	}
}

func TestCheckConnection_DoesNotCheckAfterASuccess(t *testing.T) {
	mr := miniredis.RunT(t)
	c := NewClient(mr.Addr(), "")
	defer func() { _ = c.Close() }()

	err := c.CheckConnection(context.Background(), 3, 10*time.Millisecond, GiveUpWhen(func(context.Context) error {
		t.Error("the check ran although the first attempt succeeded")
		return errors.New("never")
	}))

	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
}

// redkey-robin#150: Redis closes the connection as part of SHUTDOWN, and go-redis retries a command whose connection
// ended in EOF. The retry finds the port of the node that did shut down closed, so a node that shut down fine was
// reported as a failure ("connection refused"). The listener closes before the connection, so that the port is closed
// when the client sees the EOF.
func TestShutdownSaveDoesNotRetryAfterTheConnectionIsClosed(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		_, _ = conn.Read(make([]byte, 512))
		_ = ln.Close()
		_ = conn.Close()
	}()

	c := NewClient(ln.Addr().String(), "")
	defer func() { _ = c.Close() }()
	if err := c.ShutdownSave(context.Background()); err != nil {
		t.Fatalf("the node closed the connection, as it does when it shuts down: got %v", err)
	}
}

func TestShutdownSaveReportsAFailure(t *testing.T) {
	mr := miniredis.RunT(t)
	addr := mr.Addr()
	mr.Close()

	c := NewClient(addr, "")
	defer func() { _ = c.Close() }()
	if err := c.ShutdownSave(context.Background()); err == nil {
		t.Fatal("a node that cannot be reached did not shut down cleanly")
	}
}

func TestForgetErrors(t *testing.T) {
	unknown := errors.New("CLUSTER FORGET 4f3c on 10.0.0.1:6379: ERR Unknown node 4f3c")
	master := errors.New("CLUSTER FORGET 4f3c on 10.0.0.1:6379: ERR Can't forget my master!")
	for name, tc := range map[string]struct {
		err             error
		unknown, master bool
	}{
		"no error":            {nil, false, false},
		"an unknown node":     {unknown, true, false},
		"the master of it":    {master, false, true},
		"another failure":     {errors.New("dial tcp 10.0.0.1:6379: i/o timeout"), false, false},
		"wrapped unknown one": {fmt.Errorf("forgetting: %w", unknown), true, false},
	} {
		if IsUnknownNode(tc.err) != tc.unknown || IsForgetMyMaster(tc.err) != tc.master {
			t.Errorf("%s: IsUnknownNode = %v, IsForgetMyMaster = %v, want %v and %v", name,
				IsUnknownNode(tc.err), IsForgetMyMaster(tc.err), tc.unknown, tc.master)
		}
	}
}
