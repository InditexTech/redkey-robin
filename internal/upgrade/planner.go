// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package upgrade

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// Input is what Plan needs to decide the next step of an upgrade.
type Input struct {
	Snapshot Snapshot
	// Record is the persisted progress, nil when none exists. A record of another configuration
	// must not be passed.
	Record    *Record
	Config    string
	ConfigUID string
}

// Plan decides the next step of the upgrade from the live topology and the persisted record. It is
// pure: the caller persists Decision.Record before running Decision.Actions.
func Plan(in Input) Decision {
	p := planner{t: analyze(in.Snapshot), config: in.Config, configUID: in.ConfigUID}
	rec := in.Record
	if rec != nil && !rec.Matches(in.Config, in.ConfigUID) {
		rec = nil
	}

	d := Decision{}
	d.Substatus, d.Partition = p.mirror(rec)
	if rec != nil && rec.Phase == PhaseDone {
		d.Done = true
		return d
	}
	if wait := p.notReady(rec); wait != "" {
		d.Wait = wait
		return d
	}
	if a, ok := p.strayAction(rec); ok {
		d.Actions = []Action{a}
		return d
	}
	if rec != nil {
		if a, ok := p.surplusAction(rec); ok {
			d.Actions = []Action{a}
			return d
		}
	}
	switch {
	case rec == nil:
		return p.planStart(d)
	case rec.Phase == PhaseTransfer:
		return p.planTransfer(rec, d)
	case rec.Phase == PhaseRecycle:
		return p.planRecycle(rec, d)
	}
	d.Blocked = fmt.Sprintf("unknown upgrade record phase %q", rec.Phase)
	return d
}

type planner struct {
	t         topology
	config    string
	configUID string
}

// topology is the live shard layout derived from a snapshot.
type topology struct {
	snap Snapshot
	// owners are the ordinals of the primaries that own slots, ascending.
	owners []int
	// members maps each owner to its shard: the owner followed by its replicas, ascending.
	members map[int][]int
	// groupOf maps every shard member to its owner.
	groupOf map[int]int
	// followed reports, by node ID, whether some pod replicates that node.
	followed map[string]bool
}

func analyze(s Snapshot) topology {
	t := topology{snap: s, members: map[int][]int{}, groupOf: map[int]int{}, followed: map[string]bool{}}
	ownerByID := map[string]int{}
	for _, p := range s.Pods {
		if !p.Reachable || p.ID == "" {
			continue
		}
		if p.Master && p.Slots > 0 {
			t.owners = append(t.owners, p.Ordinal)
			ownerByID[p.ID] = p.Ordinal
			t.members[p.Ordinal] = []int{p.Ordinal}
			t.groupOf[p.Ordinal] = p.Ordinal
		}
		if !p.Master && p.MasterID != "" {
			t.followed[p.MasterID] = true
		}
	}
	for _, p := range s.Pods {
		if !p.Reachable || p.Master || p.MasterID == "" {
			continue
		}
		if o, ok := ownerByID[p.MasterID]; ok {
			t.members[o] = append(t.members[o], p.Ordinal)
			t.groupOf[p.Ordinal] = o
		}
	}
	return t
}

func (t topology) pod(ordinal int) Pod { return t.snap.Pods[ordinal] }

func (t topology) isOwner(ordinal int) bool {
	o, ok := t.groupOf[ordinal]
	return ok && o == ordinal
}

// free reports whether the pod holds no shard data: it neither owns slots nor replicates an owner.
func (t topology) free(ordinal int) bool {
	_, member := t.groupOf[ordinal]
	return !member
}

// clean reports whether the pod is an empty primary nobody replicates, ready to join a reserve.
func (t topology) clean(ordinal int) bool {
	p := t.pod(ordinal)
	return p.Master && p.Slots == 0 && p.Keys == 0 && !t.followed[p.ID]
}

func (t topology) hasExtra(ordinals []int) bool {
	return slices.ContainsFunc(ordinals, t.snap.IsExtra)
}

// pendingShards returns the owners of the shards that still run a pod with the previous template,
// excluding the shard on the extra pods, in walk order: the shard whose lowest ordinal is highest
// goes first, which on a canonical layout walks primaries P-1..0.
func (t topology) pendingShards() []int {
	var out []int
	for _, o := range t.owners {
		m := t.members[o]
		if t.hasExtra(m) {
			continue
		}
		if slices.ContainsFunc(m, func(x int) bool { return !t.pod(x).Current }) {
			out = append(out, o)
		}
	}
	slices.SortFunc(out, func(a, b int) int { return slices.Min(t.members[b]) - slices.Min(t.members[a]) })
	return out
}

// extraShard returns the owner of the shard served by extra pods, or -1.
func (t topology) extraShard() int {
	for _, o := range t.owners {
		if t.hasExtra(t.members[o]) {
			return o
		}
	}
	return -1
}

// mirror returns the substatus and partition that reflect rec on the RedkeyConfig status.
func (p planner) mirror(rec *Record) (string, int) {
	switch {
	case rec == nil:
		return "", 0
	case rec.Phase == PhaseDone:
		return SubstatusRemovingExtraNode, 0
	case rec.Final:
		return SubstatusReleasingExtraNodes, 0
	case rec.Phase == PhaseRecycle:
		return SubstatusRollingUpdate, rec.Step
	}
	for _, o := range p.t.owners {
		if slices.Contains(rec.Destination, o) {
			return SubstatusFailingOver, rec.Step
		}
	}
	return SubstatusSyncingReplicas, rec.Step
}

// notReady explains why some pod cannot take part in the upgrade yet. A source of the step in progress that
// recycledWithoutAnswer lets go is not waited for: the step deletes it next.
func (p planner) notReady(rec *Record) string {
	var reasons []string
	for _, pod := range p.t.snap.Pods {
		if p.recycledWithoutAnswer(rec, pod.Ordinal) {
			continue
		}
		switch {
		case !pod.Exists:
			reasons = append(reasons, fmt.Sprintf("pod %d does not exist", pod.Ordinal))
		case pod.Terminating:
			reasons = append(reasons, fmt.Sprintf("pod %d is terminating", pod.Ordinal))
		case !pod.Ready && pod.OOMKilled:
			// A pod that is killed again and again never gets past here: the template may not have the
			// memory the shard needs.
			reasons = append(reasons, fmt.Sprintf("pod %d is not ready after an OOM kill (if the new pod template "+
				"does not have enough memory for the shard, raise the memory limit or delete the pod to retry)",
				pod.Ordinal))
		case !pod.Ready:
			reasons = append(reasons, fmt.Sprintf("pod %d is not ready", pod.Ordinal))
		case !pod.Reachable:
			reasons = append(reasons, fmt.Sprintf("pod %d is not reachable", pod.Ordinal))
		}
	}
	if len(reasons) == 0 {
		return ""
	}
	return "waiting for pods: " + strings.Join(reasons, ", ")
}

// recycledWithoutAnswer reports whether the pod is a source of the step in progress that the step can recycle
// although it does not answer (redkey-robin#146): an ephemeral cluster, a regular pod that runs the previous
// template, outside the destination, and a shard that a destination pod already serves (the coordinated failover is
// done). Deleting the pod is what the step does next, and the shard does not need it: the step attaches the other
// destination pods to the new owner first (Redis may leave them following the old one, which is this pod), and the
// pod is only recycled once they are synced replicas of it (planRecycle, and the guard of the executor). A pod that
// is being deleted or does not exist is still waited for, and so is a pod of a persistent cluster: its volume keeps
// an identity and data that only a reset can clear, and the liveness probe restarts its Redis.
func (p planner) recycledWithoutAnswer(rec *Record, ordinal int) bool {
	t := p.t
	pod := t.pod(ordinal)
	if !t.snap.Ephemeral || rec == nil || rec.Final || (rec.Phase != PhaseTransfer && rec.Phase != PhaseRecycle) {
		return false
	}
	if !pod.Exists || pod.Terminating || (pod.Ready && pod.Reachable) || pod.Current || t.snap.IsExtra(ordinal) {
		return false
	}
	if !slices.Contains(rec.Source, ordinal) || slices.Contains(rec.Destination, ordinal) {
		return false
	}
	owner := -1
	for _, x := range append(slices.Clone(rec.Source), rec.Destination...) {
		if t.isOwner(x) {
			if owner >= 0 {
				return false
			}
			owner = x
		}
	}
	return owner >= 0 && slices.Contains(rec.Destination, owner)
}

// strayAction attaches a free pod to a shard that lacks replicas, outside the step in progress. A
// pod recreated empty (for instance by a node drain) is otherwise left out of every shard and
// missing from the reserves. Extra pods only rejoin the shard on extra pods and regular pods only
// regular shards, so the extra pods can always be released as a whole.
func (p planner) strayAction(rec *Record) (Action, bool) {
	t := p.t
	if t.snap.ReplicasPerPrimary == 0 {
		return Action{}, false
	}
	inRecord := map[int]bool{}
	if rec != nil {
		for _, x := range append(slices.Clone(rec.Source), rec.Destination...) {
			inRecord[x] = true
		}
	}
	for _, o := range t.owners {
		if inRecord[o] || len(t.members[o])-1 >= t.snap.ReplicasPerPrimary {
			continue
		}
		extraShard := t.hasExtra(t.members[o])
		for _, pod := range t.snap.Pods {
			x := pod.Ordinal
			if inRecord[x] || !t.free(x) || t.snap.IsExtra(x) != extraShard {
				continue
			}
			if pod.Master && pod.Keys > 0 {
				return Action{Kind: ActionReset, Pod: x, Owner: -1}, true
			}
			return Action{Kind: ActionAttach, Pod: x, Target: o}, true
		}
	}
	return Action{}, false
}

// surplusAction releases a replica of a shard that has more replicas than replicasPerPrimary and is not
// part of the step in progress, so that it becomes a free pod. A pod that was cut off when the step
// opened is left out of the record; when it comes back Redis makes it one more replica of the pod that
// took over its slots, and nothing would use it again: it is not free, so no step can pick it as a
// destination, and it is not a source, so no step recycles it. A pod that still runs the previous
// template is recycled and one that runs the new template is reset, and the shard keeps
// replicasPerPrimary synced replicas (the protectors) all the time.
func (p planner) surplusAction(rec *Record) (Action, bool) {
	t := p.t
	r := t.snap.ReplicasPerPrimary
	inStep := func(x int) bool { return slices.Contains(rec.Source, x) || slices.Contains(rec.Destination, x) }
	for _, o := range t.owners {
		replicas := t.members[o][1:]
		if len(replicas) <= r || t.pod(o).Persisting {
			continue
		}
		var spare []int
		for _, x := range replicas {
			if !inStep(x) {
				spare = append(spare, x)
			}
		}
		// The pods with the previous template go first: they have to be recycled anyway.
		slices.SortStableFunc(spare, func(a, b int) int {
			switch pa, pb := t.pod(a).Current, t.pod(b).Current; {
			case pa == pb:
				return 0
			case pb:
				return -1
			default:
				return 1
			}
		})
		for _, x := range spare {
			var protectors []int
			for _, y := range replicas {
				if pod := t.pod(y); y != x && len(protectors) < r && pod.LinkUp && !pod.Syncing && !pod.Persisting {
					protectors = append(protectors, y)
				}
			}
			if len(protectors) < r {
				continue
			}
			kind := ActionReset
			if !t.pod(x).Current {
				kind = ActionRecycle
			}
			return Action{Kind: kind, Pod: x, Owner: o, Protectors: protectors}, true
		}
	}
	return Action{}, false
}

// planStart opens the first step when no record exists: at the start of the upgrade, or after the
// record was lost between two steps.
func (p planner) planStart(d Decision) Decision {
	t := p.t
	for _, o := range t.owners {
		if n := len(t.members[o]) - 1; n > t.snap.ReplicasPerPrimary {
			d.Blocked = fmt.Sprintf("the shard served by pod %d has %d replicas, more than %d: a shard transfer "+
				"was interrupted and the upgrade record is missing; the upgrade cannot resume safely",
				o, n, t.snap.ReplicasPerPrimary)
			return d
		}
	}
	return p.startStep(nil, d)
}

// startStep persists the record of the next step. reserve proposes the destination pods; when nil
// or unsuitable, the destination is chosen among free pods running the new template.
func (p planner) startStep(reserve []int, d Decision) Decision {
	t := p.t
	size := 1 + t.snap.ReplicasPerPrimary
	pending := t.pendingShards()
	extra := t.extraShard()

	var rec *Record
	switch {
	case len(pending) > 0:
		dest, d2, ok := p.pickReserve(reserve, size, true, d)
		if !ok {
			return d2
		}
		rec = &Record{Phase: PhaseTransfer, Step: len(pending) - 1, Source: t.members[pending[0]], Destination: dest}
	case extra >= 0:
		if t.hasExtra(reserve) {
			reserve = nil
		}
		dest, d2, ok := p.pickReserve(reserve, size, false, d)
		if !ok {
			return d2
		}
		rec = &Record{Phase: PhaseTransfer, Final: true, Source: t.members[extra], Destination: dest}
	default:
		rec = &Record{Phase: PhaseRecycle, Final: true, Source: t.snap.ExtraOrdinals()}
	}
	rec.Version, rec.Config, rec.ConfigUID = RecordVersion, p.config, p.configUID
	rec.Source = slices.Sorted(slices.Values(rec.Source))
	rec.Destination = slices.Sorted(slices.Values(rec.Destination))
	d.Record = rec
	d.Substatus, d.Partition = p.mirror(rec)
	return d
}

// pickReserve selects size free pods running the new template as the destination of a step. The
// proposed reserve is used when it qualifies. Otherwise the extra pods are preferred when allowed
// (the first step), then the lowest free regular ordinals. Free pods that still carry state are
// reset first.
func (p planner) pickReserve(proposed []int, size int, allowExtra bool, d Decision) ([]int, Decision, bool) {
	t := p.t
	usable := func(x int) bool {
		return t.free(x) && t.pod(x).Current && (allowExtra || !t.snap.IsExtra(x))
	}
	var dest []int
	switch {
	case len(proposed) == size && !slices.ContainsFunc(proposed, func(x int) bool { return !usable(x) }):
		dest = proposed
	case allowExtra && !slices.ContainsFunc(t.snap.ExtraOrdinals(), func(x int) bool { return !usable(x) }):
		dest = t.snap.ExtraOrdinals()
	default:
		for _, pod := range t.snap.Pods {
			if len(dest) < size && usable(pod.Ordinal) && !t.snap.IsExtra(pod.Ordinal) {
				dest = append(dest, pod.Ordinal)
			}
		}
	}
	if len(dest) < size {
		d.Wait = fmt.Sprintf("not enough free pods running the new template to receive the next shard: "+
			"found %v, need %d", dest, size)
		return nil, d, false
	}
	var resets []Action
	for _, x := range dest {
		if !t.clean(x) {
			resets = append(resets, Action{Kind: ActionReset, Pod: x, Owner: -1})
		}
	}
	if len(resets) > 0 {
		d.Actions = resets
		return nil, d, false
	}
	return dest, d, true
}

// shardOwner returns the single primary that owns slots among the pods of a step. ok is false when
// the decision must stop (d explains why).
func (p planner) shardOwner(rec *Record, d Decision) (int, Decision, bool) {
	t := p.t
	var owners []int
	for _, x := range append(slices.Clone(rec.Source), rec.Destination...) {
		if t.isOwner(x) {
			owners = append(owners, x)
		}
	}
	switch len(owners) {
	case 1:
		if t.snap.ReplicasPerPrimary == 0 {
			// Without replicas a replica is never expected. Membership healing points the temporary
			// replica of a lost shard at a live primary to be able to forget the lost one, so the
			// destination may follow another shard: it holds nothing that is needed, and it is released.
			for _, x := range rec.Destination {
				if o, member := t.groupOf[x]; member && o != x && o != owners[0] {
					d.Actions = []Action{{Kind: ActionReset, Pod: x, Owner: o}}
					return -1, d, false
				}
			}
		}
		return owners[0], d, true
	case 0:
		if next, ok := p.adoptOwner(rec); ok {
			d.Record = next
			d.Substatus, d.Partition = p.mirror(next)
			return -1, d, false
		}
		for _, x := range append(slices.Clone(rec.Source), rec.Destination...) {
			if pod := t.pod(x); !pod.Master && pod.MasterID != "" {
				d.Wait = fmt.Sprintf("no pod of the shard being upgraded (pods %v and %v) owns slots; "+
					"waiting for Redis to promote one of its replicas", rec.Source, rec.Destination)
				return -1, d, false
			}
		}
		if t.snap.ReplicasPerPrimary == 0 {
			// Without replicas nothing can take a lost shard over. An ephemeral primary that was lost
			// (the one the shard had just moved to, while the source was being recycled) took its data
			// with it, and its slots are served by other pods now: the step has no shard to move, and
			// waiting for one would block the upgrade for ever. Start over from the live topology.
			return -1, p.startStep(nil, d), false
		}
		d.Blocked = fmt.Sprintf("no pod of the shard being upgraded (pods %v and %v) owns slots any more",
			rec.Source, rec.Destination)
	default:
		if t.snap.ReplicasPerPrimary == 0 {
			// Without replicas each owner is a shard on its own, and nothing will make one of the pods
			// of the step give its slots up: the slots of a lost primary were covered again on the
			// destination while the source owns its own. The step has no single shard to move, and
			// waiting for it would block the upgrade for ever: start over from the live topology.
			return -1, p.startStep(nil, d), false
		}
		if top, ok := p.sameShardClaimed(owners); ok {
			// The primary of the step was cut off and Redis promoted its replica, or a failover is in progress:
			// both claim the slots of the shard until the cluster agrees, which it does by itself when they can
			// talk again, in favour of the higher config epoch (redkey-robin#152).
			d.Wait = fmt.Sprintf("pods %v of the step in progress claim the same slots (a partition or a failover "+
				"in progress); waiting for the cluster to agree on pod %d, which has the highest config epoch", owners, top)
			return -1, d, false
		}
		d.Blocked = fmt.Sprintf("pods %v of the step in progress own different slots; expected a single shard", owners)
	}
	return -1, d, false
}

// sameShardClaimed reports whether the owners all claim slots of one shard, each sharing a slot with another, and
// returns the one with the highest config epoch, which Redis gives the slots to once they can talk.
func (p planner) sameShardClaimed(owners []int) (int, bool) {
	seen := map[int]int{}
	for _, o := range owners {
		for _, slot := range expandSlots(p.t.pod(o).SlotRanges) {
			seen[slot]++
		}
	}
	top := -1
	for _, o := range owners {
		shared := false
		for _, slot := range expandSlots(p.t.pod(o).SlotRanges) {
			if seen[slot] > 1 {
				shared = true
				break
			}
		}
		if !shared {
			return -1, false
		}
		if top < 0 || p.t.pod(o).ConfigEpoch > p.t.pod(top).ConfigEpoch {
			top = o
		}
	}
	return top, top >= 0
}

// expandSlots returns the slots of a CLUSTER NODES slot field ("0-5460 5461"), leaving out the markers of
// migrating and importing slots ("[100->-id]").
func expandSlots(ranges string) []int {
	var out []int
	for _, f := range strings.Fields(ranges) {
		if strings.HasPrefix(f, "[") {
			continue
		}
		lo, hi, isRange := strings.Cut(f, "-")
		a, err := strconv.Atoi(lo)
		if err != nil {
			continue
		}
		b := a
		if isRange {
			if b, err = strconv.Atoi(hi); err != nil {
				continue
			}
		}
		for s := a; s <= b; s++ {
			out = append(out, s)
		}
	}
	return out
}

// adoptOwner handles a shard that a fault has left served by a pod outside the step in progress. The
// step records the pods of the shard when it opens, so a replica that was cut off or failing then is
// missing from it; if that replica is promoted later (the pods of the step have been lost), the
// shard is served by a pod the record does not list and no pod of the step owns slots, which would be
// waited for ever. A pod of the step that replicates a single owner outside it shows who serves the
// shard: the record then gets the pods of that owner's shard as sources, so the step carries on from
// the live topology, and the old pods are recycled with the others.
func (p planner) adoptOwner(rec *Record) (*Record, bool) {
	t := p.t
	inStep := func(x int) bool { return slices.Contains(rec.Source, x) || slices.Contains(rec.Destination, x) }
	owner := -1
	for _, x := range append(slices.Clone(rec.Source), rec.Destination...) {
		o, member := t.groupOf[x]
		if !member || o == x || inStep(o) {
			continue
		}
		if owner >= 0 && owner != o {
			return nil, false // pods of the step follow different owners: nothing says which shard it is
		}
		owner = o
	}
	if owner < 0 {
		return nil, false
	}
	next := rec.clone()
	for _, x := range t.members[owner] {
		if !inStep(x) {
			next.Source = append(next.Source, x)
		}
	}
	next.Source = slices.Sorted(slices.Values(next.Source))
	return next, true
}

// attachDestination makes every destination pod of the record a synced replica of the shard owner. It returns the
// actions to run, or a wait decision while pods sync. complete is true when nothing is left.
func (p planner) attachDestination(rec *Record, owner int, d Decision) (Decision, bool) {
	t := p.t
	var acts []Action
	var syncing, persisting []int
	if t.pod(owner).Persisting {
		// The owner may be a destination pod that Redis promoted by itself right after its sync.
		persisting = append(persisting, owner)
	}
	for _, x := range rec.Destination {
		if x == owner {
			continue
		}
		pod := t.pod(x)
		o, member := t.groupOf[x]
		switch {
		case member && o == owner:
			switch {
			case !pod.LinkUp || pod.Syncing:
				syncing = append(syncing, x)
			case pod.Persisting:
				persisting = append(persisting, x)
			}
		case member:
			return p.replaceDestination(rec, x, o, d), false
		case pod.Master && pod.Keys > 0:
			acts = append(acts, Action{Kind: ActionReset, Pod: x, Owner: -1})
		default:
			acts = append(acts, Action{Kind: ActionAttach, Pod: x, Target: owner})
		}
	}
	switch {
	case len(acts) > 0:
		d.Actions = acts
	case len(syncing) > 0:
		d.Wait = fmt.Sprintf("waiting for pods %v to finish syncing with the shard primary (pod %d)", syncing, owner)
	case len(persisting) > 0:
		// Until the AOF rewrite that follows a full sync finishes, a crash brings the pod back with the data from
		// before the sync, and as a primary it would hand that to its replicas (redkey-robin#187).
		d.Wait = fmt.Sprintf("waiting for pods %v to write the shard to their AOF (shard primary: pod %d)", persisting, owner)
	default:
		return d, true
	}
	return d, false
}

// replaceDestination swaps the destination pod x, which replicates the shard served by pod o instead of the shard that
// the step moves, for a free pod that runs the new template. A fault and the healing of the membership leave a
// destination there: a replica cannot forget a master that is gone, so healing points it at the live primary with
// the fewest replicas, whichever shard that is (redkey-robin#222). The pod stays in that shard, where it may be the
// replica the shard needs, and surplusAction releases it if the shard has one more than replicasPerPrimary. Without
// a free pod the step waits for one: the release of a surplus replica frees it.
func (p planner) replaceDestination(rec *Record, x, o int, d Decision) Decision {
	t := p.t
	best := -1
	for _, pod := range t.snap.Pods {
		y := pod.Ordinal
		if !pod.Reachable || !pod.Current || !t.free(y) || t.snap.IsExtra(y) != t.snap.IsExtra(x) ||
			slices.Contains(rec.Source, y) || slices.Contains(rec.Destination, y) {
			continue
		}
		if t.clean(y) {
			best = y
			break
		}
		if best < 0 {
			best = y
		}
	}
	if best < 0 {
		d.Wait = fmt.Sprintf("destination pod %d replicates the shard served by pod %d: waiting for a free pod "+
			"running the new template to take its place", x, o)
		return d
	}
	next := rec.clone()
	next.Destination = slices.Sorted(slices.Values(append(slices.DeleteFunc(next.Destination, func(y int) bool {
		return y == x
	}), best)))
	d.Record = next
	d.Substatus, d.Partition = p.mirror(next)
	return d
}

func (p planner) planTransfer(rec *Record, d Decision) Decision {
	owner, d, ok := p.shardOwner(rec, d)
	if !ok {
		return d
	}
	d, complete := p.attachDestination(rec, owner, d)
	if !complete {
		return d
	}
	if slices.Contains(rec.Destination, owner) {
		next := rec.clone()
		next.Phase = PhaseRecycle
		d.Record = next
		d.Substatus, d.Partition = p.mirror(next)
		return d
	}
	if !rec.Final {
		d.Substatus = SubstatusFailingOver
	}
	d.Actions = []Action{{Kind: ActionFailover, Pod: slices.Min(rec.Destination), Target: owner}}
	return d
}

func (p planner) planRecycle(rec *Record, d Decision) Decision {
	t := p.t
	owner := -1
	var protectors []int
	if len(rec.Destination) > 0 {
		o, d2, ok := p.shardOwner(rec, d)
		if !ok {
			return d2
		}
		if slices.Contains(rec.Source, o) {
			// The promoted pod failed and Redis handed the shard back to a source pod.
			next := rec.clone()
			next.Phase = PhaseTransfer
			d.Record = next
			d.Substatus, d.Partition = p.mirror(next)
			return d
		}
		d2, complete := p.attachDestination(rec, o, d)
		if !complete {
			return d2
		}
		owner = o
		for _, x := range rec.Destination {
			if x != o {
				protectors = append(protectors, x)
			}
		}
	}

	targets := slices.Clone(rec.Source)
	if rec.Final {
		for _, x := range t.snap.ExtraOrdinals() {
			if !slices.Contains(targets, x) {
				targets = append(targets, x)
			}
		}
	}
	slices.Sort(targets)
	var acts []Action
	for _, x := range targets {
		if slices.Contains(rec.Destination, x) {
			continue
		}
		if t.isOwner(x) {
			d.Blocked = fmt.Sprintf("pod %d still owns slots and cannot be recycled", x)
			return d
		}
		pod := t.pod(x)
		switch {
		case rec.Final && t.snap.IsExtra(x):
			// An extra pod that owns no slots is left as it is, a surplus replica or an empty primary: the
			// scale-down deletes it. Resetting it here made it an empty primary that knows nothing while it was
			// still an endpoint of the Service, and a client that refreshed its slot map from it failed a request
			// with CLUSTERDOWN (redkey-robin#154). An extra pod that comes back on a retained volume with this
			// state is reset before the next operation meets it (sanitizeExtraNodes, FindStaleScaleUpNodes).
		case !pod.Current:
			acts = append(acts, Action{Kind: ActionRecycle, Pod: x, Owner: owner, Protectors: protectors})
		case !t.clean(x):
			acts = append(acts, Action{Kind: ActionReset, Pod: x, Owner: owner, Protectors: protectors})
		}
	}
	if len(acts) > 0 {
		d.Actions = acts
		return d
	}
	if rec.Final {
		next := rec.clone()
		next.Phase = PhaseDone
		d.Record = next
		d.Substatus, d.Partition = p.mirror(next)
		d.Done = true
		return d
	}
	return p.startStep(rec.Source, d)
}
