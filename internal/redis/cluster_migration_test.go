// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseMigrationTasks_ReadsBothProtocols(t *testing.T) {
	resp3 := []any{
		map[any]any{"id": "aaa", "state": "completed", "slots": "0-10"},
		map[any]any{"id": "bbb", "state": "streaming"},
	}
	resp2 := []any{
		[]any{"id", "aaa", "slots", "0-10", "state", "completed"},
		[]any{"id", "bbb", "state", "streaming"},
	}
	want := []MigrationTask{{ID: "aaa", State: "completed", Slots: "0-10"}, {ID: "bbb", State: "streaming"}}

	for name, reply := range map[string]any{"RESP3": resp3, "RESP2": resp2} {
		got := parseMigrationTasks(reply)
		slices.SortFunc(got, func(a, b MigrationTask) int { return cmp.Compare(a.ID, b.ID) })
		if !slices.Equal(got, want) {
			t.Errorf("%s: got %v, want %v", name, got, want)
		}
	}
	if got := parseMigrationTasks(nil); len(got) != 0 {
		t.Errorf("an empty reply has no tasks, got %v", got)
	}
}

func TestMigrationTask_OnlyCompletedAndCanceledAreOver(t *testing.T) {
	for state, want := range map[string]bool{
		"completed": true, "canceled": true, "failed": false, "streaming": false, "": false,
	} {
		if got := (MigrationTask{State: state}).Terminal(); got != want {
			t.Errorf("state %q: Terminal() = %v, want %v", state, got, want)
		}
	}
}

func TestStallDetector(t *testing.T) {
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	at := func(seconds int) time.Time { return t0.Add(time.Duration(seconds) * time.Second) }
	done := MigrationTask{ID: "new", State: "completed"}
	running := MigrationTask{ID: "new", State: "streaming"}
	old := MigrationTask{ID: "old", State: "completed"}

	t.Run("a rebalance that has not run a task is not judged", func(t *testing.T) {
		d := newStallDetector(t0, time.Minute, []MigrationTask{old})
		if d.observe(at(600), []MigrationTask{old}) {
			t.Fatal("the tasks of before the rebalance are not its own")
		}
	})
	t.Run("a task that finished and nothing after it", func(t *testing.T) {
		d := newStallDetector(t0, time.Minute, []MigrationTask{old})
		if d.observe(at(5), []MigrationTask{old, done}) {
			t.Fatal("it has just finished a task")
		}
		if d.observe(at(64), []MigrationTask{old, done}) {
			t.Fatal("59 s without activity is below the limit")
		}
		if !d.observe(at(65), []MigrationTask{old, done}) {
			t.Fatal("a minute after the last task finished it must be stalled")
		}
	})
	t.Run("a task that runs is activity for as long as it runs", func(t *testing.T) {
		d := newStallDetector(t0, time.Minute, nil)
		for s := 5; s <= 3600; s += 5 {
			if d.observe(at(s), []MigrationTask{running}) {
				t.Fatalf("stalled at %d s with a task running", s)
			}
		}
	})
	t.Run("a new task after a pause starts the count again", func(t *testing.T) {
		d := newStallDetector(t0, time.Minute, nil)
		d.observe(at(5), []MigrationTask{done})
		d.observe(at(50), []MigrationTask{done})
		next := MigrationTask{ID: "next", State: "streaming"}
		if d.observe(at(100), []MigrationTask{done, next}) {
			t.Fatal("a task that starts is activity")
		}
		if d.observe(at(140), []MigrationTask{done, {ID: "next", State: "completed"}}) {
			t.Fatal("a task that finishes is activity")
		}
		if !d.observe(at(200), []MigrationTask{done, {ID: "next", State: "completed"}}) {
			t.Fatal("it must stall a minute after the last activity")
		}
	})
}

func TestParseMigrationTasks_ReadsEveryField(t *testing.T) {
	reply := []any{[]any{
		"id", "496d", "slots", "200-300", "source", "8b8e", "dest", "d826", "operation", "import", "state", "failed",
		"last_error", "Main channel - Failed to sync with source node: Connection refused", "retries", "4",
		"create_time", "1797599065651",
	}}
	want := MigrationTask{
		ID: "496d", State: "failed", Operation: "import", Slots: "200-300", Source: "8b8e", Dest: "d826",
		LastError: "Main channel - Failed to sync with source node: Connection refused", Retries: 4,
	}
	if got := parseMigrationTasks(reply); len(got) != 1 || got[0] != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

// withStallWatch makes the watch quick for a test and restores it afterwards.
func withStallWatch(t *testing.T) {
	t.Helper()
	limit, interval := rebalanceStallLimit, rebalanceWatchInterval
	rebalanceStallLimit, rebalanceWatchInterval = 300*time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() { rebalanceStallLimit, rebalanceWatchInterval = limit, interval })
}

func fakeRedisCLI(t *testing.T, script string) {
	t.Helper()
	original := newRedisCLICommand
	newRedisCLICommand = func(ctx context.Context, _ []string, env map[string]string) *RedisCLICommand {
		return newCLICommand(ctx, "sh", []string{"-c", script}, env)
	}
	t.Cleanup(func() { newRedisCLICommand = original })
}

func TestClient_ClusterRebalance_StalledIsCancelled(t *testing.T) {
	withStallWatch(t)
	fakeRedisCLI(t, "sleep 30")
	var polls atomic.Int32
	client := NewClient("127.0.0.1:6379", "")
	// After the task finishes the cluster cannot be read any more: it is not activity, and the stall is still found.
	client.pollTasks = func(context.Context) ([]MigrationTask, error) {
		switch polls.Add(1) {
		case 1:
			return nil, nil
		case 2:
			return []MigrationTask{{ID: "t1", State: "completed"}}, nil
		default:
			return nil, errors.New("LOADING Redis is loading the dataset in memory")
		}
	}

	started := time.Now()
	_, err := client.ClusterRebalance(context.Background())

	if !errors.Is(err, ErrRebalanceStalled) {
		t.Fatalf("err = %v, want it to wrap ErrRebalanceStalled", err)
	}
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Fatalf("it took %s: redis-cli was not cancelled", elapsed)
	}
}

func TestClient_ClusterRebalance_ATaskThatRunsIsNotStalled(t *testing.T) {
	withStallWatch(t)
	fakeRedisCLI(t, "sleep 1; printf 'done\\n'")
	var polls atomic.Int32
	client := NewClient("127.0.0.1:6379", "")
	client.pollTasks = func(context.Context) ([]MigrationTask, error) {
		if polls.Add(1) == 1 {
			return nil, nil
		}
		return []MigrationTask{{ID: "t1", State: "streaming"}}, nil
	}

	if _, err := client.ClusterRebalance(context.Background()); err != nil {
		t.Fatalf("a rebalance with a task running must not be cancelled: %v", err)
	}
}

func TestClient_ClusterRebalance_WithoutMigrationTasksIsNotWatched(t *testing.T) {
	withStallWatch(t)
	fakeRedisCLI(t, "sleep 1; printf 'done\\n'")
	client := NewClient("127.0.0.1:6379", "")
	client.pollTasks = func(context.Context) ([]MigrationTask, error) {
		return nil, errors.New("ERR unknown subcommand 'MIGRATION'")
	}

	if _, err := client.ClusterRebalance(context.Background()); err != nil {
		t.Fatalf("a server without atomic slot migration must not be judged: %v", err)
	}
}

func TestInProgressKeepsTheTasksThatStillMoveTheirSlots(t *testing.T) {
	view := []ClusterNode{
		{ID: "a", Addr: "10.0.0.1:6379@16379", Flags: "myself,master"},
		{ID: "b", Addr: "10.0.0.2:6379@16379", Flags: "master"},
		{ID: "c", Addr: "10.0.0.3:6379@16379", Flags: "master,fail"},
		{ID: "d", Addr: ":0@0", Flags: "master,noaddr"},
		{ID: "e", Addr: "10.0.0.5:6379@16379", Flags: "master,fail?"},
	}
	tasks := []MigrationTask{
		{ID: "t5", Operation: "import", Source: "a", Dest: "b", State: "send-bulk-and-stream"},
		{ID: "t1", Operation: "import", Source: "b", Dest: "a", State: "connecting"},
		{ID: "t2", Operation: "import", Source: "c", Dest: "a", State: "connecting"},
		{ID: "t3", Operation: "import", Source: "d", Dest: "a", State: "failed"},
		{ID: "t4", Operation: "import", Source: "x", Dest: "a", State: "connecting"},
		{ID: "t6", Operation: "import", Source: "a", Dest: "b", State: "completed"},
		{ID: "t7", Operation: "import", Source: "e", Dest: "a", State: "connecting"},
	}
	running := inProgress(tasks, view)
	ids := make([]string, 0, len(running))
	for _, task := range running {
		ids = append(ids, task.ID)
	}
	// t2 and t3 have an end that is failing or has no address, t4 an end that the node does not know: the orphan
	// sweep cancels them. t6 is over. A node that is only suspected (fail?) is still alive.
	if want := []string{"t1", "t5", "t7"}; !slices.Equal(ids, want) {
		t.Fatalf("in progress = %v, want %v", ids, want)
	}
}

func TestMigrationsInProgressErrorNamesTheTasks(t *testing.T) {
	err := error(&MigrationsInProgressError{Tasks: []MigrationTask{{
		ID: "4f33af803c03aef6", Operation: "import", Slots: "12288-13653",
		Source: "3598b9aa9237de4e", Dest: "c7c45e7d583243de", State: "send-bulk-and-stream",
	}}})
	if !errors.Is(err, ErrMigrationsInProgress) {
		t.Fatal("the error is not ErrMigrationsInProgress")
	}
	want := "a slot migration is in progress: import of slots 12288-13653 from 3598b9aa to c7c45e7d " +
		"(task 4f33af80, send-bulk-and-stream)"
	if err.Error() != want {
		t.Fatalf("error = %q, want %q", err, want)
	}
}

// `nofailover` is the flag of a node that is kept from taking a shard over, and it contains "fail": the tasks of a
// primary that carries it are read like the ones of any other (redkey-robin#233).
func TestHasAnyFlagComparesWholeFlags(t *testing.T) {
	for flags, want := range map[string]bool{
		"master":                   false,
		"myself,master,nofailover": false,
		"master,fail":              true,
		"master,fail?":             true,
		"master,noaddr":            true,
		"master,nofailover,fail":   true,
		"":                         false,
	} {
		if got := hasAnyFlag(flags, "fail", "fail?", "noaddr"); got != want {
			t.Errorf("hasAnyFlag(%q, fail, fail?, noaddr) = %v, want %v", flags, got, want)
		}
	}
}
