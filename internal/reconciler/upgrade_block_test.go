// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// blockLog is a ClusterReconciler with a clock that the test moves and the log it writes, one line per entry.
type blockLog struct {
	cr  *ClusterReconciler
	buf *bytes.Buffer
	at  time.Time
}

func newBlockLog() *blockLog {
	b := &blockLog{buf: &bytes.Buffer{}, at: time.Date(2026, 12, 21, 14, 36, 19, 0, time.UTC)}
	b.cr = &ClusterReconciler{
		logger: slog.New(slog.NewTextHandler(b.buf, &slog.HandlerOptions{Level: slog.LevelDebug})),
		now:    func() time.Time { return b.at },
	}
	return b
}

// note is a cycle of the upgrade that finds the given reason (empty is no block), after the time that has passed, and
// returns the level at which it was logged ("" when it was not).
func (b *blockLog) note(after time.Duration, reason string) string {
	b.at = b.at.Add(after)
	b.buf.Reset()
	b.cr.noteUpgradeBlock(reason)
	for _, level := range []string{"ERROR", "WARN", "DEBUG"} {
		if strings.Contains(b.buf.String(), "level="+level) {
			return level
		}
	}
	return ""
}

// A block that a failover leaves for a moment and that the next snapshot resolves is not something to look at: it was
// logged as an error in the soak (redkey-robin#204, run 50814242238) and failed the spec that checks that Robin
// logged none.
func TestNoteUpgradeBlockIsAWarningUntilItLasts(t *testing.T) {
	b := newBlockLog()
	const reason = "destination pod 5 belongs to the shard served by pod 1"

	if got := b.note(0, reason); got != "WARN" {
		t.Fatalf("the first cycle of a block was logged at %q, want WARN", got)
	}
	if got := b.note(5*time.Second, reason); got != "DEBUG" {
		t.Errorf("the next cycle of the same block was logged at %q, want DEBUG", got)
	}
	if got := b.note(upgradeBlockEscalation-10*time.Second, ""); got != "" {
		t.Errorf("a block that went away was logged at %q, want nothing", got)
	}
}

func TestNoteUpgradeBlockIsAnErrorOnceWhenItLasts(t *testing.T) {
	b := newBlockLog()
	const reason = "pods 2 and 5 both claim slots 0-5460"

	b.note(0, reason)
	if got := b.note(upgradeBlockEscalation-time.Second, reason); got != "DEBUG" {
		t.Fatalf("a block that has not lasted a minute was logged at %q, want DEBUG", got)
	}
	if got := b.note(time.Second, reason); got != "ERROR" {
		t.Fatalf("a block that lasted a minute was logged at %q, want ERROR", got)
	}
	if !strings.Contains(b.buf.String(), "blockedFor=1m0s") {
		t.Errorf("the error does not say for how long it was blocked: %s", b.buf.String())
	}
	if got := b.note(30*time.Second, reason); got != "DEBUG" {
		t.Errorf("the next cycle of a block that was already an error was logged at %q, want DEBUG", got)
	}
}

// The time counts from the cycle in which the upgrade became blocked, whatever the reason is, and a new reason is logged
// at the level that the block has reached.
func TestNoteUpgradeBlockKeepsCountingWhenTheReasonChanges(t *testing.T) {
	b := newBlockLog()

	b.note(0, "destination pod 5 belongs to the shard served by pod 1")
	if got := b.note(20*time.Second, "pods 2 and 5 both claim slots 0-5460"); got != "WARN" {
		t.Errorf("a new reason within the minute was logged at %q, want WARN", got)
	}
	if got := b.note(upgradeBlockEscalation, "pods 2 and 5 both claim slots 0-5460"); got != "ERROR" {
		t.Errorf("the same block after a minute was logged at %q, want ERROR", got)
	}
	if got := b.note(time.Second, "pod 3 is not the replica of pod 1"); got != "ERROR" {
		t.Errorf("a new reason of a block that already lasted was logged at %q, want ERROR", got)
	}
}

// A block that went away and came back is a new one: it starts as a warning again.
func TestNoteUpgradeBlockStartsAgainAfterItWentAway(t *testing.T) {
	b := newBlockLog()
	const reason = "destination pod 5 belongs to the shard served by pod 1"

	b.note(0, reason)
	b.note(upgradeBlockEscalation, reason)
	b.note(time.Second, "")
	if got := b.note(time.Second, reason); got != "WARN" {
		t.Errorf("a block that came back was logged at %q, want WARN", got)
	}
	if got := b.note(upgradeBlockEscalation-time.Second, reason); got != "DEBUG" {
		t.Errorf("the new block was logged at %q before a minute, want DEBUG", got)
	}
}

func TestNoteUpgradeBlockWorksWithoutAClock(t *testing.T) {
	var out bytes.Buffer
	cr := &ClusterReconciler{logger: slog.New(slog.NewTextHandler(&out, nil))}

	cr.noteUpgradeBlock("a reason")

	if !strings.Contains(out.String(), "level=WARN") {
		t.Errorf("the block was not logged: %q", out.String())
	}
}
