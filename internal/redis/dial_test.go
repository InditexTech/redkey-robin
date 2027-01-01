// SPDX-FileCopyrightText: 2027 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

// A command to the address of a pod that is gone took 25 s: go-redis dialed five times, 5 s each (redkey-robin#265).
func TestCommandToANodeThatDoesNotAnswerCostsOneDialTimeout(t *testing.T) {
	opts := clientOptions("192.0.2.1:6379", "")
	opts.DialTimeout = time.Second
	opts.Dialer = redialRefused(func(ctx context.Context, _, _ string) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	c := &Client{client: goredis.NewClient(opts), addr: opts.Addr}
	defer func() { _ = c.Close() }()

	start := time.Now()
	if _, err := c.GetClusterNodes(context.Background()); err == nil {
		t.Fatal("expected an error")
	}
	if took := time.Since(start); took >= 2*opts.DialTimeout {
		t.Errorf("the command took %s, with a dial timeout of %s", took, opts.DialTimeout)
	}
}

func TestCommandReachesARedisThatIsStarting(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	c := NewClient(addr, "")
	defer func() { _ = c.Close() }()
	m := miniredis.NewMiniRedis()
	defer m.Close()
	started := make(chan error, 1)
	time.AfterFunc(2*refusedDialPause, func() { started <- m.StartAddr(addr) })

	err = c.CheckConnection(context.Background(), 1, time.Minute)

	if startErr := <-started; startErr != nil {
		t.Skipf("the port was taken meanwhile: %v", startErr)
	}
	if err != nil {
		t.Errorf("a refused connection was not tried again: %v", err)
	}
}
