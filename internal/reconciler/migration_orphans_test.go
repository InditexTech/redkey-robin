// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"slices"
	"testing"
	"time"

	"github.com/inditextech/redkey-robin/internal/redis"
)

// The view of the node that imports slots 1366-2730 (pod 2 in the chaos soak of #153): pod 3 owned them and was deleted.
func orphanView(ownerFlags string) []redis.ClusterNode {
	return []redis.ClusterNode{
		{ID: "pod-0", Flags: "master", Slots: "0-1365 4096-8191"},
		{ID: "pod-2", Flags: "myself,master", Slots: "8192-12287"},
		{ID: "pod-1", Flags: "master", Slots: "12288-16383"},
		{ID: "pod-3", Flags: ownerFlags, Slots: "1366-4095"},
	}
}

func TestMigrationPeerGone(t *testing.T) {
	importing := redis.MigrationTask{ID: "t", Operation: "import", Slots: "1366-2730", Source: "pod-3", Dest: "pod-2"}
	cases := []struct {
		name string
		task redis.MigrationTask
		view []redis.ClusterNode
		want bool
	}{
		{"the owner of the slots answers", importing, orphanView("master"), false},
		{"the owner is suspected", importing, orphanView("master,fail?"), true},
		{"the owner is failing", importing, orphanView("master,fail"), true},
		{"the owner has no address", importing, orphanView("master,fail,noaddr"), true},
		{"no node owns the slots", importing, orphanView("master")[:3], true},
		{
			// With a replica the task takes its source from the promoted replica: the dead source does not matter.
			name: "a replica took the slots of the dead source over",
			task: importing,
			view: append(orphanView("slave,fail"), redis.ClusterNode{ID: "pod-7", Flags: "master", Slots: "1366-4095"}),
			want: false,
		},
		{
			name: "the slots are already the reporting node's",
			task: importing,
			view: []redis.ClusterNode{{ID: "pod-2", Flags: "myself,master", Slots: "1366-2730 8192-12287"}},
			want: false,
		},
		{
			name: "a migration whose destination is gone",
			task: redis.MigrationTask{Operation: "migrate", Slots: "1366-2730", Dest: "pod-2"},
			view: []redis.ClusterNode{{ID: "pod-3", Flags: "myself,master", Slots: "1366-4095"}, {ID: "pod-2", Flags: "master,fail"}},
			want: true,
		},
		{
			name: "a migration whose destination answers",
			task: redis.MigrationTask{Operation: "migrate", Slots: "1366-2730", Dest: "pod-2"},
			view: []redis.ClusterNode{{ID: "pod-3", Flags: "myself,master", Slots: "1366-4095"}, {ID: "pod-2", Flags: "master"}},
			want: false,
		},
		{"slots that cannot be read are not judged", redis.MigrationTask{Operation: "import", Slots: "x"}, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := migrationPeerGone(tc.task, tc.view); got != tc.want {
				t.Fatalf("migrationPeerGone = %v, want %v", got, tc.want)
			}
		})
	}
}

// An import whose source was deleted, in a cluster without replicas, was retried about 5900 times in three hours: it is
// cancelled once its source has been gone for the limit, whatever its state, and a task whose other end answers never
// is (#153).
func TestOrphanMigrations_Due(t *testing.T) {
	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	at := func(seconds int) time.Time { return t0.Add(time.Duration(seconds) * time.Second) }
	ids := func(tasks []redis.MigrationTask) []string {
		out := make([]string, 0, len(tasks))
		for _, t := range tasks {
			out = append(out, t.ID)
		}
		return out
	}
	orphan := func(state string) redis.MigrationTask {
		return redis.MigrationTask{ID: "orphan", State: state, Operation: "import", Slots: "1366-2730"}
	}
	gone, back := orphanView("master,fail"), orphanView("master")

	t.Run("a task whose source stays gone is due after the limit, connecting or failed", func(t *testing.T) {
		o := NewOrphanMigrations(2*time.Minute, nil)
		for s := 0; s < 120; s += 10 {
			state := []string{"connecting", "failed"}[s/10%2]
			if due := o.due(at(s), "pod-2", []redis.MigrationTask{orphan(state)}, gone); len(due) != 0 {
				t.Fatalf("due at %d s: %v", s, ids(due))
			}
		}
		if due := o.due(at(120), "pod-2", []redis.MigrationTask{orphan("connecting")}, gone); !slices.Equal(ids(due), []string{"orphan"}) {
			t.Fatalf("due at 120 s = %v, want the orphan", ids(due))
		}
	})
	t.Run("a source that comes back starts the count again", func(t *testing.T) {
		o := NewOrphanMigrations(2*time.Minute, nil)
		o.due(at(0), "pod-2", []redis.MigrationTask{orphan("failed")}, gone)
		o.due(at(60), "pod-2", []redis.MigrationTask{orphan("connecting")}, back)
		if due := o.due(at(150), "pod-2", []redis.MigrationTask{orphan("failed")}, gone); len(due) != 0 {
			t.Fatalf("the source was back at 60 s: %v", ids(due))
		}
	})
	t.Run("a task that is over is never due", func(t *testing.T) {
		o := NewOrphanMigrations(2*time.Minute, nil)
		o.due(at(0), "pod-2", []redis.MigrationTask{orphan("failed")}, gone)
		if due := o.due(at(300), "pod-2", []redis.MigrationTask{orphan("canceled")}, gone); len(due) != 0 {
			t.Fatalf("due: %v", ids(due))
		}
	})
	t.Run("a task is counted per node, and a node that was replaced is forgotten", func(t *testing.T) {
		o := NewOrphanMigrations(2*time.Minute, nil)
		o.due(at(0), "pod-2", []redis.MigrationTask{orphan("failed")}, gone)
		if due := o.due(at(130), "pod-0", []redis.MigrationTask{orphan("failed")}, gone); len(due) != 0 {
			t.Fatalf("pod-0 reports it for the first time: %v", ids(due))
		}
		o.forgetOthers([]string{"pod-0"})
		if due := o.due(at(140), "pod-2", []redis.MigrationTask{orphan("failed")}, gone); len(due) != 0 {
			t.Fatalf("what was known of pod-2 was dropped: %v", ids(due))
		}
	})
	t.Run("a task whose source answers is never due, however long it runs", func(t *testing.T) {
		o := NewOrphanMigrations(2*time.Minute, nil)
		for s := 0; s <= 3600; s += 30 {
			if due := o.due(at(s), "pod-2", []redis.MigrationTask{orphan("streaming")}, back); len(due) != 0 {
				t.Fatalf("due at %d s: %v", s, ids(due))
			}
		}
	})
}

// The node that imports retries a task and keeps its tasks in memory, so a destination that restarted has none, and the
// migration that its source keeps stays failed for ever. In the soak without replicas of run 50875555115 one blocked
// every rebalance of a cluster for 16 minutes (redkey-robin#207).
func TestMigrationLostByPeer(t *testing.T) {
	failed := redis.MigrationTask{ID: "t1", Operation: "migrate", State: "failed", Slots: "2731-4095", Source: "pod-0", Dest: "pod-3"}
	view := func(destFlags string) []redis.ClusterNode {
		return []redis.ClusterNode{
			{ID: "pod-0", Flags: "myself,master", Slots: "2731-8191"},
			{ID: "pod-3", Addr: "10.0.0.3:6379@16379", IP: "10.0.0.3", Flags: destFlags},
		}
	}
	answers := func(tasks ...redis.MigrationTask) map[string]*orphanReport {
		return map[string]*orphanReport{"10.0.0.3:6379": {tasks: tasks, read: true}}
	}
	cases := []struct {
		name    string
		task    redis.MigrationTask
		view    []redis.ClusterNode
		reports map[string]*orphanReport
		want    bool
	}{
		{"the destination restarted and has no task", failed, view("master"), answers(), true},
		{"the destination has other tasks but not this one", failed, view("master"),
			answers(redis.MigrationTask{ID: "other", Operation: "import", State: "completed"}), true},
		{"the destination lists the task, whatever its state", failed, view("master"),
			answers(redis.MigrationTask{ID: "t1", Operation: "import", State: "connecting"}), false},
		{"the destination did not answer", failed, view("master"),
			map[string]*orphanReport{"10.0.0.3:6379": {read: false}}, false},
		{"the destination was not read", failed, view("master"), map[string]*orphanReport{}, false},
		{"the destination is failing", failed, view("master,fail"), answers(), false},
		{"the destination is not in the view", failed, view("master")[:1], answers(), false},
		{"the migration is running", redis.MigrationTask{ID: "t1", Operation: "migrate", State: "send-bulk-and-stream", Dest: "pod-3"},
			view("master"), answers(), false},
		{"an import retries by itself", redis.MigrationTask{ID: "t1", Operation: "import", State: "failed", Dest: "pod-3"},
			view("master"), answers(), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := migrationLostByPeer(tc.task, tc.view, tc.reports); got != tc.want {
				t.Fatalf("migrationLostByPeer = %v, want %v", got, tc.want)
			}
		})
	}
}

// A destination that is only slow to show its task is not judged at once: the migration is cancelled once it has not
// been listed for the limit in a row, and not at all if the destination lists it again.
func TestOrphanMigrations_DueWhenTheDestinationLostTheTask(t *testing.T) {
	t0 := time.Date(2026, 12, 21, 21, 4, 0, 0, time.UTC)
	at := func(seconds int) time.Time { return t0.Add(time.Duration(seconds) * time.Second) }
	task := redis.MigrationTask{ID: "t1", Operation: "migrate", State: "failed"}
	lost, listed := func(redis.MigrationTask) bool { return true }, func(redis.MigrationTask) bool { return false }

	o := NewOrphanMigrations(2*time.Minute, nil)
	if due := o.dueWhere(at(0), "pod-0", []redis.MigrationTask{task}, lost); len(due) != 0 {
		t.Fatalf("due as soon as it was lost: %v", due)
	}
	if due := o.dueWhere(at(119), "pod-0", []redis.MigrationTask{task}, lost); len(due) != 0 {
		t.Fatalf("due before the limit: %v", due)
	}
	if due := o.dueWhere(at(120), "pod-0", []redis.MigrationTask{task}, lost); len(due) != 1 {
		t.Fatalf("due at the limit = %v, want the task", due)
	}

	o = NewOrphanMigrations(2*time.Minute, nil)
	o.dueWhere(at(0), "pod-0", []redis.MigrationTask{task}, lost)
	o.dueWhere(at(60), "pod-0", []redis.MigrationTask{task}, listed)
	if due := o.dueWhere(at(150), "pod-0", []redis.MigrationTask{task}, lost); len(due) != 0 {
		t.Fatalf("the destination listed the task at 60 s and the count started again: %v", due)
	}
}
