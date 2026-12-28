// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

// Package upgrade implements the shard-by-shard Rolling N+1 upgrade.
//
// A shard is a primary that owns slots plus the replicas that follow it. The upgrade moves one
// shard at a time to a reserve of 1+R pods that already run the new pod template: the reserve
// attaches as replicas of the shard's primary, completes a full synchronization, and a coordinated
// CLUSTER FAILOVER promotes one of them. The shard's previous pods then hold no data of their own,
// are recycled with the new template and become the reserve of the next shard. The reserve of the
// first shard is the set of extra pods added to the StatefulSet; the shard left on them is handed
// over the same way at the end, and the extra pods are removed. No slot is migrated.
//
// StatefulSet ordinals only identify pods and order the walk; roles always come from the live
// topology. Progress is persisted in a Record so the upgrade resumes where it was after Robin or
// any pod restarts.
package upgrade

import (
	"encoding/json"
	"fmt"
	"slices"
)

// Substatus values mirrored on the RedkeyConfig while a Rolling N+1 upgrade runs. They match the
// redkey-operator API constants; Robin keeps its own copy so it does not depend on an operator
// release that defines them.
const (
	SubstatusSyncingReplicas     = "SyncingReplicas"
	SubstatusFailingOver         = "FailingOver"
	SubstatusRollingUpdate       = "RollingUpdate"
	SubstatusReleasingExtraNodes = "ReleasingExtraNodes"
	SubstatusRemovingExtraNode   = "RemovingExtraNode"
)

// Phase is the stage of the step recorded in a Record.
type Phase string

const (
	// PhaseTransfer moves the source shard to the destination pods: they replicate its primary,
	// sync, and one of them is promoted with a coordinated failover.
	PhaseTransfer Phase = "Transfer"
	// PhaseRecycle frees the source pods once the destination serves the shard: pods running the
	// previous template are recycled, the others reset to empty primaries.
	PhaseRecycle Phase = "Recycle"
	// PhaseDone means every shard runs on upgraded regular pods and the extra pods are released.
	PhaseDone Phase = "Done"
)

// RecordVersion is the schema version of Record.
const RecordVersion = 1

// Record is the persisted progress of a Rolling N+1 upgrade. It is written in a single operation
// before any action that depends on it, so a restarted Robin resumes the same step.
type Record struct {
	Version   int    `json:"version"`
	Config    string `json:"config"`
	ConfigUID string `json:"configUID"`
	Phase     Phase  `json:"phase"`
	// Final marks the step that hands over the shard served by the extra pods.
	Final bool `json:"final,omitempty"`
	// Step counts down the shards still to upgrade, mirrored as status.substatus.upgradingPartition.
	Step int `json:"step"`
	// Source and Destination are the ordinals of the pods the shard moves from and to.
	Source      []int `json:"source"`
	Destination []int `json:"destination"`
}

// Matches reports whether the record belongs to the given configuration and schema version.
func (r *Record) Matches(config, configUID string) bool {
	return r != nil && r.Version == RecordVersion && r.Config == config && r.ConfigUID == configUID
}

// Encode serializes the record.
func (r *Record) Encode() (string, error) {
	b, err := json.Marshal(r)
	if err != nil {
		return "", fmt.Errorf("encoding upgrade record: %w", err)
	}
	return string(b), nil
}

// DecodeRecord parses a serialized record.
func DecodeRecord(s string) (*Record, error) {
	var r Record
	if err := json.Unmarshal([]byte(s), &r); err != nil {
		return nil, fmt.Errorf("decoding upgrade record: %w", err)
	}
	return &r, nil
}

// clone returns a deep copy of the record.
func (r *Record) clone() *Record {
	c := *r
	c.Source = slices.Clone(r.Source)
	c.Destination = slices.Clone(r.Destination)
	return &c
}

// Pod is the state of one StatefulSet pod: its Kubernetes status and, when reachable, its own
// Redis view (see redis.SelfState).
type Pod struct {
	Ordinal int
	Exists  bool
	// Up is whether the Redis container runs and has an address (see PodInput).
	Up          bool
	Terminating bool
	// Current reports whether the pod runs the StatefulSet's desired pod template revision.
	Current bool
	// OOMKilled reports whether the pod's Redis container was last terminated by an OOM kill.
	OOMKilled bool
	Addr      string
	Reachable bool

	ID       string
	Master   bool
	MasterID string
	Slots    int
	// SlotRanges are the slots the pod claims in its own view, as CLUSTER NODES lists them ("0-5460 5461").
	SlotRanges string
	// ConfigEpoch is the config epoch of the pod in its own view: of two pods that claim the same slots, Redis gives
	// them to the one with the higher epoch.
	ConfigEpoch int
	Keys        int64
	LinkUp      bool
	Syncing     bool
	// Persisting reports whether the pod has not yet written its data to its AOF (see redis.SelfState): after a
	// full sync, a crash would bring it back with the data from before the sync.
	Persisting bool
}

// Snapshot is the state of every pod of the cluster during an upgrade, regular and extra.
type Snapshot struct {
	Primaries          int
	ReplicasPerPrimary int
	// Ephemeral reports whether the cluster keeps no data on volumes.
	Ephemeral bool
	// Pods holds one entry per ordinal, from 0 to Total()-1.
	Pods []Pod
}

// Regular returns the number of regular (non-extra) pods.
func (s Snapshot) Regular() int { return s.Primaries * (1 + s.ReplicasPerPrimary) }

// Total returns the number of pods during the upgrade, extra pods included.
func (s Snapshot) Total() int { return s.Regular() + 1 + s.ReplicasPerPrimary }

// IsExtra reports whether ordinal is one of the extra pods added for the upgrade.
func (s Snapshot) IsExtra(ordinal int) bool { return ordinal >= s.Regular() }

// ExtraOrdinals returns the ordinals of the extra pods.
func (s Snapshot) ExtraOrdinals() []int {
	out := make([]int, 0, 1+s.ReplicasPerPrimary)
	for o := s.Regular(); o < s.Total(); o++ {
		out = append(out, o)
	}
	return out
}

// ActionKind is the kind of change the executor applies to a pod.
type ActionKind string

const (
	// ActionAttach makes Pod a replica of Target (CLUSTER REPLICATE), meeting it first if needed.
	ActionAttach ActionKind = "Attach"
	// ActionFailover promotes Pod, a synced replica of Target, with a coordinated CLUSTER FAILOVER.
	ActionFailover ActionKind = "Failover"
	// ActionRecycle deletes Pod so the StatefulSet recreates it with the new template. Persistent
	// pods are reset to a pristine empty primary first so they do not reload stale data.
	ActionRecycle ActionKind = "Recycle"
	// ActionReset turns Pod into a pristine empty primary without deleting it, and makes the
	// cluster forget its previous ID.
	ActionReset ActionKind = "Reset"
)

// Action is a change to apply to one pod. For Recycle and Reset, Owner and Protectors describe the
// shard that must stay protected while the action runs (Owner -1 when there is none): the executor
// re-checks, right before acting, that Owner owns slots and every protector is a linked replica of
// it.
type Action struct {
	Kind       ActionKind
	Pod        int
	Target     int
	Owner      int
	Protectors []int
}

// String renders the action for logs.
func (a Action) String() string {
	switch a.Kind {
	case ActionAttach, ActionFailover:
		return fmt.Sprintf("%s(pod %d -> primary %d)", a.Kind, a.Pod, a.Target)
	default:
		return fmt.Sprintf("%s(pod %d)", a.Kind, a.Pod)
	}
}

// Decision is the outcome of planning one reconcile iteration.
type Decision struct {
	// Record, when set, must be persisted before running Actions.
	Record *Record
	// Actions to run, in order.
	Actions []Action
	// Substatus and Partition mirror the record on the RedkeyConfig status ("" keeps the current).
	Substatus string
	Partition int
	// Wait explains why nothing can be done yet.
	Wait string
	// Blocked explains why the upgrade cannot continue safely without intervention.
	Blocked string
	// Done reports that every shard is upgraded and the extra pods can be removed.
	Done bool
}
