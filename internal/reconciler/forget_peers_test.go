// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/inditextech/redkey-robin/internal/health"
)

// redkey-robin#150: a peer that had already forgotten the node answers "Unknown node", which is what was asked for,
// and a replica of the node refuses, which is handled by moving it to a live primary: neither is a failure to warn
// about. Only another reply is.
func TestForgetFromAllPeers_OnlyWarnsAboutWhatFailed(t *testing.T) {
	unknown, replica, broken := startStubNode(t, "a"), startStubNode(t, "b"), startStubNode(t, "c")
	unknown.forgetReply = "-ERR Unknown node 4f3c"
	replica.forgetReply = "-ERR Can't forget my master!"
	broken.forgetReply = "-ERR the cluster is not available"

	var out bytes.Buffer
	hr := newTestHealthReconciler(nil, nil)
	hr.logger = slog.New(slog.NewTextHandler(&out, nil))

	followers := hr.forgetFromAllPeers(context.Background(), []health.Node{
		{Name: "a", Addr: unknown.addr()}, {Name: "b", Addr: replica.addr()}, {Name: "c", Addr: broken.addr()},
	}, "", "4f3c")

	if len(followers) != 1 || followers[0] != replica.addr() {
		t.Errorf("followers = %v, want only the replica of the node (%s)", followers, replica.addr())
	}
	logged := out.String()
	if strings.Count(logged, "Failed to forget node from peer") != 1 || !strings.Contains(logged, "peer="+broken.addr()) {
		t.Errorf("want one warning, about %s, got:\n%s", broken.addr(), logged)
	}
}
