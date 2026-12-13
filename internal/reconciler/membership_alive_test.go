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

	mu     sync.Mutex
	forgot []string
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

func (s *stubNode) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		args, err := readCommand(r)
		if err != nil {
			return
		}
		switch strings.ToUpper(strings.Join(args[:min(2, len(args))], " ")) {
		case "CLUSTER MYID":
			writeBulk(conn, s.id)
		case "CLUSTER NODES":
			writeBulk(conn, s.nodes)
		case "CLUSTER FORGET":
			s.mu.Lock()
			s.forgot = append(s.forgot, args[2])
			s.mu.Unlock()
			_, _ = io.WriteString(conn, "+OK\r\n")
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
