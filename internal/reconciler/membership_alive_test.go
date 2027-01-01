// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/inditextech/redkey-robin/internal/config"
	"github.com/inditextech/redkey-robin/internal/health"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// stubNode is a minimal Redis server that answers the CLUSTER commands membership healing sends, and
// records the FORGETs it gets.
type stubNode struct {
	ln    net.Listener
	id    string
	nodes string
	// forgetReply is the reply to CLUSTER FORGET ("-ERR Unknown node ..."), "+OK" when empty.
	forgetReply string
	// failoverReply is the reply to CLUSTER FAILOVER, "+OK" when empty.
	failoverReply string
	// info is the reply to INFO replication; without it the node answers "-ERR unknown command".
	info string

	mu       sync.Mutex
	forgot   []string
	seen     []string
	commands [][]string
}

func startStubNode(t *testing.T, id string) *stubNode {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &stubNode{ln: ln, id: id}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serve(conn)
		}
	}()
	return s
}

func (s *stubNode) port() int { return s.ln.Addr().(*net.TCPAddr).Port }

func (s *stubNode) addr() string { return fmt.Sprintf("127.0.0.1:%d", s.port()) }

func (s *stubNode) forgotten() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.forgot...)
}

// received reports whether the node got the command (for instance "INFO REPLICATION").
func (s *stubNode) received(command string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Contains(s.seen, command)
}

// commandsOf returns the arguments of every command that starts with the given words (for instance
// "CLUSTER SETSLOT"), in the order the node got them.
func (s *stubNode) commandsOf(prefix string) [][]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out [][]string
	for _, args := range s.commands {
		if strings.ToUpper(strings.Join(args[:min(2, len(args))], " ")) == prefix {
			out = append(out, args)
		}
	}
	return out
}

func (s *stubNode) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		args, err := readCommand(r)
		if err != nil {
			return
		}
		command := strings.ToUpper(strings.Join(args[:min(2, len(args))], " "))
		s.mu.Lock()
		s.seen = append(s.seen, command)
		s.commands = append(s.commands, args)
		s.mu.Unlock()
		switch command {
		case "CLUSTER MYID":
			writeBulk(conn, s.id)
		case "CLUSTER NODES":
			writeBulk(conn, s.nodes)
		case "INFO REPLICATION":
			if s.info == "" {
				_, _ = io.WriteString(conn, "-ERR unknown command\r\n")
				continue
			}
			writeBulk(conn, s.info)
		case "CLUSTER REPLICATE":
			_, _ = io.WriteString(conn, "+OK\r\n")
		case "CLUSTER FAILOVER":
			reply := s.failoverReply
			if reply == "" {
				reply = "+OK"
			}
			_, _ = io.WriteString(conn, reply+"\r\n")
		case "CLUSTER FORGET":
			s.mu.Lock()
			s.forgot = append(s.forgot, args[2])
			s.mu.Unlock()
			reply := s.forgetReply
			if reply == "" {
				reply = "+OK"
			}
			_, _ = io.WriteString(conn, reply+"\r\n")
		default:
			_, _ = io.WriteString(conn, "-ERR unknown command\r\n")
		}
	}
}

// readCommand reads one RESP array of bulk strings.
func readCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	n, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, "*")))
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for range n {
		header, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		size, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(header, "$")))
		if err != nil {
			return nil, err
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:size]))
	}
	return args, nil
}

func writeBulk(w io.Writer, s string) {
	_, _ = fmt.Fprintf(w, "$%d\r\n%s\r\n", len(s), s)
}

const (
	seedNodeID   = "1111111111111111111111111111111111111111"
	victimNodeID = "2222222222222222222222222222222222222222"
	otherNodeID  = "3333333333333333333333333333333333333333"
)

// healFailingReplica runs membership healing of an ephemeral cluster seen from a seed that lists a
// replica in fail, and returns the seed and whether healing changed anything. The replica is the
// stub node at victimAddr, or whatever answers (or not) at the given address.
func healFailingReplica(t *testing.T, victimAddr string) (*stubNode, bool) {
	t.Helper()
	seed := startStubNode(t, seedNodeID)
	seed.nodes = strings.Join([]string{
		fmt.Sprintf("%s %s myself,master - 0 0 1 connected 0-16383", seedNodeID, seed.addr()+"@1"+strconv.Itoa(seed.port())),
		fmt.Sprintf("%s %s@1%s slave,fail %s 0 1 1 disconnected", victimNodeID, victimAddr,
			victimAddr[strings.LastIndex(victimAddr, ":")+1:], seedNodeID),
	}, "\n") + "\n"

	hr := NewHealthReconciler(nil, func(addr, password string) *redis.Client {
		return redis.NewClient(addr, password)
	}, config.NewRuntimeConfig(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	changed, err := hr.HealMembership(context.Background(),
		[]health.Node{{Name: "seed", Addr: seed.addr()}}, "", false, true)
	if err != nil {
		t.Fatal(err)
	}
	return seed, changed
}

func TestHealMembershipKeepsAFailingNodeThatStillAnswersWithItsID(t *testing.T) {
	victim := startStubNode(t, victimNodeID)

	seed, changed := healFailingReplica(t, victim.addr())

	if got := seed.forgotten(); len(got) != 0 {
		t.Fatalf("a node that is flagged fail but answers with its own ID was forgotten: %v", got)
	}
	if changed {
		t.Error("healing reported a change when there was nothing to do")
	}
}

func TestHealMembershipForgetsAFailingNodeThatAnswersWithAnotherID(t *testing.T) {
	victim := startStubNode(t, otherNodeID)

	seed, _ := healFailingReplica(t, victim.addr())

	if got := seed.forgotten(); len(got) != 1 || got[0] != victimNodeID {
		t.Fatalf("a failing entry whose address now belongs to another node must be forgotten, got %v", got)
	}
}

func TestHealMembershipForgetsAFailingNodeThatDoesNotAnswer(t *testing.T) {
	gone := startStubNode(t, victimNodeID)
	addr := gone.addr()
	_ = gone.ln.Close()

	seed, _ := healFailingReplica(t, addr)

	if got := seed.forgotten(); len(got) != 1 || got[0] != victimNodeID {
		t.Fatalf("a failing node that does not answer must be forgotten, got %v", got)
	}
}

const replicaNodeID = "4444444444444444444444444444444444444444"

// healMovedNode runs membership healing, on a persistent cluster, from a seed that lists victimNodeID at an
// address that is no pod (a persistent pod restarted with another IP, whose peers still list the old one),
// next to a pod that answers as the node with movedID. With movedID = victimNodeID the node is alive at
// its new address; with another ID the entry is a ghost. When slots is not empty the entry owns them, and
// a replica of it is listed too. It returns the three nodes: the seed, the pod and the replica.
func healMovedNode(t *testing.T, movedID, flags, slots string) (seed, moved, replica *stubNode) {
	t.Helper()
	seed = startStubNode(t, seedNodeID)
	moved = startStubNode(t, movedID)
	replica = startStubNode(t, replicaNodeID)
	line := func(id string, n *stubNode, flags, primary, state string) string {
		return fmt.Sprintf("%s %s@1%d %s %s 0 0 1 %s", id, n.addr(), n.port(), flags, primary, state)
	}
	seed.nodes = strings.Join([]string{
		line(seedNodeID, seed, "myself,master", "-", "connected 5461-16383"),
		fmt.Sprintf("%s 10.9.9.9:6379@16379 %s %s 0 0 1 disconnected %s", victimNodeID, flags, seedNodeID, slots),
	}, "\n") + "\n"
	if slots != "" {
		seed.nodes += line(replicaNodeID, replica, "slave", victimNodeID, "connected") + "\n"
	}
	moved.nodes = line(movedID, moved, "myself,master", "-", "connected") + "\n"
	replica.nodes = line(replicaNodeID, replica, "myself,slave", victimNodeID, "connected") + "\n"

	hr := NewHealthReconciler(nil, func(addr, password string) *redis.Client {
		return redis.NewClient(addr, password)
	}, config.NewRuntimeConfig(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if _, err := hr.HealMembership(context.Background(), []health.Node{
		{Name: "seed", Addr: seed.addr()},
		{Name: "moved", Addr: moved.addr()},
		{Name: "replica", Addr: replica.addr()},
	}, "", false, false); err != nil {
		t.Fatal(err)
	}
	return seed, moved, replica
}

func forgottenAnywhere(nodes ...*stubNode) []string {
	var out []string
	for _, n := range nodes {
		out = append(out, n.forgotten()...)
	}
	return out
}

func TestHealMembershipKeepsASlotlessNodeThatIsAliveUnderAnotherAddress(t *testing.T) {
	seed, moved, replica := healMovedNode(t, victimNodeID, "slave", "")

	if got := forgottenAnywhere(seed, moved, replica); len(got) != 0 {
		t.Fatalf("a node that is alive under another address was forgotten: %v", got)
	}
}

func TestHealMembershipForgetsAStaleSlotlessNodeNobodyAnswersFor(t *testing.T) {
	seed, moved, replica := healMovedNode(t, otherNodeID, "slave", "")

	if got := forgottenAnywhere(seed, moved, replica); len(got) == 0 {
		t.Fatal("the entry of a node that is nowhere must still be forgotten")
	}
}

func TestHealMembershipDoesNotPromoteTheReplicaOfAMasterThatIsAliveUnderAnotherAddress(t *testing.T) {
	_, _, replica := healMovedNode(t, victimNodeID, "master", "0-5460")

	if replica.received("INFO REPLICATION") || replica.received("CLUSTER FAILOVER") {
		t.Fatal("the replica of a master that is alive under another address was looked at for a takeover")
	}
}

func TestHealMembershipLooksForAReplicaToPromoteWhenTheMasterIsNowhere(t *testing.T) {
	_, _, replica := healMovedNode(t, otherNodeID, "master", "0-5460")

	if !replica.received("INFO REPLICATION") {
		t.Fatal("a slot-owning entry of a node that is nowhere must still get its replica considered for a takeover")
	}
}

func TestLiveNodeAddresses(t *testing.T) {
	views := [][]redis.ClusterNode{
		{
			entry("a", "10.0.0.1:6379@16379", "myself,master", "-", ""),
			entry("b", "10.0.0.2:6379@16379", "master", "-", ""),
		},
		nil,
		{
			entry("b", "10.0.0.7:6379@16379", "myself,master", "-", ""),
			entry("a", "10.0.0.9:6379@16379", "master", "-", ""),
			{ID: "noip", Flags: "myself,master,noaddr"},
		},
	}

	got := liveNodeAddresses(views)

	if len(got) != 2 || got["a"] != "10.0.0.1" || got["b"] != "10.0.0.7" {
		t.Errorf("liveNodeAddresses = %v, want only what each node says about itself", got)
	}
}

// promoteFromSeed runs PromoteReplicasOfDeadPrimaries from a seed that lists victimNodeID as a failed primary that owns
// slots, at the address of victim, and a replica of it. It returns the replica.
func promoteFromSeed(t *testing.T, victimAddr string, victimPort int) (*stubNode, bool) {
	t.Helper()
	seed := startStubNode(t, seedNodeID)
	replica := startStubNode(t, replicaNodeID)
	seed.nodes = strings.Join([]string{
		fmt.Sprintf("%s %s@1%d myself,master - 0 0 1 connected 5461-16383", seedNodeID, seed.addr(), seed.port()),
		fmt.Sprintf("%s %s@1%d master,fail - 0 0 2 disconnected 0-5460", victimNodeID, victimAddr, victimPort),
		fmt.Sprintf("%s %s@1%d slave %s 0 0 2 connected", replicaNodeID, replica.addr(), replica.port(), victimNodeID),
	}, "\n") + "\n"
	replica.nodes = fmt.Sprintf("%s %s@1%d myself,slave %s 0 0 2 connected\n",
		replicaNodeID, replica.addr(), replica.port(), victimNodeID)
	promoted, err := newMembershipHealer().PromoteReplicasOfDeadPrimaries(context.Background(), []health.Node{
		{Name: "seed", Addr: seed.addr()}, {Name: "replica", Addr: replica.addr()},
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	return replica, promoted
}

func TestPromoteReplicasOfDeadPrimariesConsidersTheReplicaOfAPrimaryThatIsGone(t *testing.T) {
	gone := startStubNode(t, victimNodeID)
	addr, port := gone.addr(), gone.port()
	_ = gone.ln.Close()

	replica, _ := promoteFromSeed(t, addr, port)

	if !replica.received("INFO REPLICATION") {
		t.Fatal("the replica of a failed primary that no longer answers must be considered for a takeover")
	}
}

// A primary that the cluster flags failed but that answers with its own ID is cut off, not gone: Redis promotes its
// replica if it has to, and promoting it from here would take the shard from a primary that is alive.
func TestPromoteReplicasOfDeadPrimariesLeavesAPartitionedPrimaryAlone(t *testing.T) {
	alive := startStubNode(t, victimNodeID)

	replica, promoted := promoteFromSeed(t, alive.addr(), alive.port())

	if promoted || replica.received("INFO REPLICATION") {
		t.Fatal("the replica of a failed primary that still answers with its own ID must be left alone")
	}
	if got := forgottenAnywhere(replica, alive); len(got) != 0 {
		t.Fatalf("PromoteReplicasOfDeadPrimaries must not forget anything, got %v", got)
	}
}
