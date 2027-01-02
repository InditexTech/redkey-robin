<!--
SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)

SPDX-License-Identifier: Apache-2.0
-->

# AGENTS.md

Reference guide for AI agents and automated tools working on the Redkey Robin codebase.

---

## Project Summary

**Redkey Robin** is the companion runtime used by Redkey Operator to process configuration rollouts for a single `Redkey`.

It runs as a standalone Go binary that:

- connects to the Kubernetes API,
- watches the `RedkeyConfig` custom resources produced by Redkey Operator,
- selects the next actionable config revision for one cluster,
- advances config lifecycle state sequentially through the reconciliation loop, and
- exposes Prometheus metrics for the process.

Today, Robin focuses on orchestration of `RedkeyConfig` progression rather than cluster deployment. It operates per cluster instance, using `--cluster-name` and `--namespace` to scope its work.

### Technology Stack

| Layer | Technology |
| ----- | ---------- |
| Language | Go 1.27.5 |
| Runtime style | Standalone controller-style daemon |
| Kubernetes client | [controller-runtime](https://sigs.k8s.io/controller-runtime) v0.25.2 |
| API dependency | `github.com/inditextech/redkey-operator/api/v1beta1` via local `replace ../redkey-operator` |
| Metrics | [Prometheus client_golang](https://github.com/prometheus/client_golang) |
| Testing | Go `testing`, [Ginkgo v2](https://github.com/onsi/ginkgo) + [Gomega](https://github.com/onsi/gomega), [envtest](https://sigs.k8s.io/controller-runtime/tools/setup-envtest) |
| Linting | [golangci-lint](https://github.com/golangci/golangci-lint) v2.14.0 |

---

## Repository Layout

Key paths to understand before changing code:

- `cmd/main.go`: process entrypoint, flag parsing, startup wiring.
- `internal/config/`: shared runtime configuration consumed by the process.
- `internal/health/`: health/readiness endpoints and related plumbing.
- `internal/kubernetes/`: Kubernetes client helpers and cluster interactions.
- `internal/metrics/`: Prometheus collection and export logic.
- `internal/panics/`: the shared panic recovery (`Recover`, `Supervise`) and the `redkey_robin_panics_total` counter.
- `internal/progress/`: the tracker that decides when the configuration being applied has made no progress, and the `redkey_robin_config_progressing` and `redkey_robin_config_no_progress_seconds` gauges.
- `internal/reconciler/`: config selection, state transitions, and reconciliation loop.
- `internal/upgrade/`: shard-by-shard Rolling N+1 engine (pure planner, step record, executor).
- `internal/redis/`: Redis connectivity, INFO/CLUSTER parsing, and helpers.
- `test/integration/`: envtest-based integration coverage.

Operational assumptions:

- Robin is a single-cluster runtime: one process instance is scoped to one `Redkey`.
- The sibling checkout at `../redkey-operator` is part of the expected local layout and provides the CRD/API types used by this module.
- Integration tests load CRDs from `../redkey-operator/config/crd/bases`.

---

## Build Commands

All common operations are driven by `make`. Tools that are not yet present are downloaded automatically into `bin/`.

This repository does not use Maven. There is no `pom.xml` or `mvnw` in Robin, so agents must not suggest `mvn` commands here. If an external workflow or template expects Maven goals/phases, use the following equivalents.

### Maven goal equivalents

| Maven goal or phase | Robin command | Notes |
| ------------------- | ------------- | ----- |
| `mvn validate` | `make tidy && make fmt && make vet && make lint` | Closest pre-test validation sequence. |
| `mvn test` | `make test` | Unit tests only. Generates `cover.out`. |
| `mvn failsafe:integration-test` | `make test-integration` | Runs integration tests (envtest and real `redis-server` processes). |
| `mvn failsafe:verify` | `make test-integration` | Same integration suite; there is no separate Maven-style verify step. |
| `mvn verify` | `make lint && make test-all` | Preferred full local quality gate. |
| `mvn package` | `make build` | Produces `bin/robin`. |
| `mvn install` | not applicable | No Maven-style local artifact install phase exists. |

### Prerequisites (installed manually)

- Go 1.27+
- Make
- curl and a C toolchain (`cc`, `make`), to build `redis-server`/`redis-cli` for the integration tests (`make redis`)
- Docker or Podman (only needed for image build targets)
- Access to the sibling `../redkey-operator` checkout, because this module imports its API types through a local `replace`

### Dependency and formatting tasks

```shell
make tidy        # go mod tidy
make fmt         # go fmt ./...
make vet         # go vet ./...
make lint        # golangci-lint run
make lint-fix    # golangci-lint run --fix
make lint-config # validates golangci-lint configuration
```

### Binary build

```shell
make build       # go build -o bin/robin cmd/main.go
```

### Local execution

```shell
make run                                 # runs Robin locally
make run CLUSTER_NAME=mycluster NAMESPACE=mynamespace
```

Robin requires `--cluster-name` and `--namespace`. It also exposes `--metrics-bind-address`, `--reconcile-interval`, `--reconcile-interval-on-error`, `--reconcile-interval-on-wait` and `--no-progress-threshold`.

### Container image

```shell
make docker-build              # builds image tagged as localhost:5005/redkey-robin:<VERSION>
make docker-push               # pushes the image
make docker-buildx             # cross-platform build (linux/amd64 + linux/arm64) and push
```

Override the image tag with `IMG=<registry>/<name>:<tag>`.

The base images (`golang`, `debian`) and the frontend of the `# syntax` line are pinned by digest, and refreshed by hand (the `Dockerfile` says how; Dependabot only takes security updates in this repository). The `golang` image only bootstraps the build: `GOTOOLCHAIN=go${GOLANG_VERSION}` makes `go` download that exact toolchain and a guard fails the build if the Go in use is another one, so `GOLANG_VERSION` (`Makefile` and `ARG` of the `Dockerfile`) is the only place that sets the Go version of the image.

The image bundles a `redis-cli` built from a pinned Redis version, controlled by `REDIS_CLIENT_VERSION` in the `Makefile` (with a matching default `ARG REDIS_CLIENT_VERSION` in the `Dockerfile`). Whenever the Redis server version is bumped in the samples or Helm charts, align `REDIS_CLIENT_VERSION` to the same version so the bundled `redis-cli` matches the deployed Redis server. Likewise, keep the `defaultRedisImage` fallback in `internal/kubernetes/objects.go` (used when a cluster does not specify an image) aligned with that same Redis version.

### Fast verification

```shell
make verify      # tidy + fmt + vet + build + test (unit tests only)
```

`make verify` is useful as a quick preflight, but it does not execute `make test-integration`. For the full local gate, use `make lint && make test-all`.

---

## Security Release Notes

Every vulnerability fix must add an entry under `Unreleased` in [CHANGELOG.md](./CHANGELOG.md). For publicly disclosed vulnerabilities, list each CVE (or a published advisory ID such as GHSA or GO if no CVE exists), link to the advisory, name the affected component or dependency and the fixed version, and briefly describe the fix. List each identifier once, even if it affects multiple components. Include those identifiers and links in the published release notes.

For embargoed reports, follow [SECURITY.md](./SECURITY.md) and defer public details until coordinated disclosure.

## Testing Instructions

### Mandatory validation for every change

For code changes in this repository, before considering the task complete, run:

```shell
make lint
make test-all
```

Use `make verify` as a fast pre-check when iterating locally, but do not treat it as a replacement for `make test-all`.

If a change only touches documentation or agent instructions, executable validation may be skipped when there is nothing meaningful to compile or run; in that case, keep the edit limited and consistent with the Makefile and repository layout.

### Recommended validation flows

```shell
make test                     # fast unit-only loop while iterating
make test-integration         # envtest + real Redis coverage for reconciler/runtime behavior
make lint && make test-all    # preferred full local gate before handing off
make build                    # optional final binary build check
make fuzz FUZZTIME=10s        # optional: fuzz the Redis output parsers when changing them
```

### Unit tests

```shell
make test
```

Runs unit tests for all packages except `e2e` and `test/integration`. Generates a coverage profile at `cover.out`.

```shell
make coverage    # generates coverage.html from cover.out
```

### Integration tests (envtest and real Redis)

Requires the envtest binaries and `redis-server`/`redis-cli`. The target installs both automatically: `make redis` downloads the Redis sources of the `REDIS_CLIENT_VERSION` tag from GitHub and builds the binaries into `bin/redis-<version>/` (only once).

```shell
make test-integration
```

The suite starts real `redis-server` processes and takes about 12 minutes, more than Go's default test timeout of 10 minutes, so the target sets `-timeout 30m`. Override it with `make test-integration INTEGRATION_TEST_TIMEOUT=45m`. A command that runs the suite by hand (`go test ./test/integration/`) needs `-timeout` as well.

Integration tests use CRDs from the sibling operator repository at `../redkey-operator/config/crd/bases` and run against envtest, not a real cluster. Specs labeled `redis` run Robin's Redis primitives against local `redis-server` processes, to cover behaviors miniredis cannot emulate (cluster gossip, persisted `nodes.conf`, AOF reloads); they take bin/redis-* first and fall back to `PATH`. Run only them with `go test ./test/integration/ -ginkgo.label-filter=redis`.

### All tests (unit + integration)

```shell
make test-all
```

There is currently no dedicated e2e target in this repository. Treat `make test-all` as the highest-fidelity automated suite available inside Robin itself.

---

## Style Guidelines

### Code conventions

- Follow standard Go idioms and the [Effective Go](https://go.dev/doc/effective_go) guidelines.
- For every change, run `make lint` and `make test-all` before finishing the task.
- Runtime entrypoint lives in `cmd/main.go`.
- Core reconciliation logic lives in `internal/reconciler/`.
- Metrics HTTP server code lives in `internal/metrics/`.
- A panic must not take the process down, because it takes the metrics server with it exactly when it is needed. Every goroutine that runs reconcile or Redis logic starts with `defer panics.Recover(logger, <component>)` (after `defer wg.Done()` when it is part of a fan-out, so that it runs first), with a hook when the unit of work needs a defined result after a panic (the fan-outs leave the value of a probe that failed, `mastersReachable` leaves "unreachable", the cluster-fix watchdog cancels the fix). A reconcile cycle and a collection cycle go through `reconcileProtected` and `collectProtected`: the cycle fails and the loop goes on, on the error interval. The long-lived goroutines of `main` run under `panics.Supervise`, which starts them again after a delay when they panic. A recovered panic is always logged at error level with its stack and counted in `redkey_robin_panics_total{component}`; never recover without it. This covers panics only, not a loop that hangs without panicking.
- Tests mirror their subject file with a `_test.go` suffix in the same package for unit coverage.
- Integration tests live under `test/integration/` and depend on envtest plus CRDs from the sibling operator repository.
- Use structured logging via `log/slog`; do not use `fmt.Print*` for operational output.
- The level of a log line says who has to act (`internal/reconciler/cycle_errors.go`): an ERROR is for what needs a person, a failure that the next cycle retries is a WARN, and a wait or a stop of Robin is an INFO. A failure that ends a cycle, or a phase of it, is logged through `logCycleError`, `retryLater` or `logRetried`, which apply `cycleErrorLevel` (`context.Canceled` is INFO, a conflict, a retried error or a network failure reaching a node is WARN), and not with `logger.Error(msg, "error", err)`, which makes every failure one: a pod deleted during a scale-down logged `Failed to remove nodes during scale down: context canceled` as an ERROR and failed a soak (#208). A node that refuses, resets, closes or does not answer a connection (`nodeUnreachable`: `ECONNREFUSED`, `ECONNRESET`, `EPIPE`, `ETIMEDOUT`, `io.EOF`, `io.ErrUnexpectedEOF`, a deadline or a `net.Error` timeout) is what a pod that a fault has just killed does to the cycle that still has its address, and the next cycle sees its replacement: `meeting nodes during upgrade scale up: ... connection refused` was an ERROR in round 88 of a 4 h soak (#218). An error of the Kubernetes API (a `*url.Error`) is not one of those and stays an ERROR. A node that stays unreachable is reported by the `Progressing` condition, not by a log line. `TestEveryErrorLogOfAnErrorIsOnPurpose` fails on a `logger.Error` call that logs an error and is not listed in it with its reason.

### Architecture conventions

- A Robin process is scoped to one `Redkey`.
- The reconciliation loop polls `RedkeyConfig` objects in sequence and should remain idempotent.
- Waits for a pod use "the pod is up" and never the `Ready` condition (#213): `podUp` in `internal/kubernetes/pod_up.go` (the pod is not terminating, is `Running`, has an IP, and its `redis` container is `Started`), which `AllPodsUp`, `RedisPodStatus.Up`, `PodSnapshot.Up` and `PodInput.Up` are built on. A readiness probe can depend on the state of the whole cluster, and Robin would wait for the repair that it has to do. "Up" does not say that Redis answers: each flow finds that out when it connects, and retries. A container restarted in place counts, except in a pod with the restart guard, where Redis stays stopped. `AllPodsUp` only counts pods that the current StatefulSet controls: fast scaling deletes it and creates it again with the same name, and the pods of the old one keep running until the garbage collector gets to them. Do not read `corev1.PodReady` or `ReadyReplicas` in a flow; the test pods (`markUp`) are up and not Ready, so a flow that depends on it fails its tests.
- State transitions that can continue synchronously may trigger an immediate re-poll, but waiting states (for example pods that are not up yet or cluster convergence) must use the configured wait interval; idle and error states use their respective configured intervals.
- Every read-modify-write of the StatefulSet (`ScaleStatefulSet`, `SetStatefulSetPartition`, `UpdateStatefulSetTemplate`, `ReconcilePVCRetention`) reads it again and retries on a conflict (`retry.RetryOnConflict`): the StatefulSet controller changes its `resourceVersion` with every status update while pods change (#168). The level of a log line says who has to act (`internal/reconciler/cycle_errors.go`, #174): ERROR is for what needs a person (a state Robin does not know how to leave, a failure it does not retry); a failure that the next cycle retries is a WARN (`retried(err)`, `logRetried`: the health remediations, the rebalance of a scale-up or scale-down, a conflict on an update, a node that will not answer again at its address, `podWillNotAnswerError`: #188); a wait is an INFO (`podNotServingError`, a pod that is not there or has no IP yet), and so is an error that is only the cancellation of a stopping Robin. An error that ends a reconcile cycle is logged with `logCycleError`, which applies that rule, wherever it is first logged (`Failed to initialize node`, `Failed to read owner Redkey`): a function that returns an error does not log it as an ERROR too. The chaos suite of the operator fails a spec on any ERROR line of Robin outside an explicit allowlist.
- Changes to CRD types come from the operator repository, not from Robin directly; keep the local module replacement aligned with the sibling checkout.
- REUSE compliance is required: every source file must have an `SPDX-FileCopyrightText` and `SPDX-License-Identifier` header.

---

## Upgrade Reconciler — Critical Design Knowledge

The Rolling N+1 upgrade is split between `internal/reconciler/upgrade_reconciler.go` (Kubernetes side: template, scale up/down, substatus) and the `internal/upgrade` package (the shard-by-shard engine). This section documents invariants that must be preserved.

### Strategy Selection

```go
fastUpgradeEligible = Ephemeral && ReplicasPerPrimary == 0 && PurgeKeysOnRebalance == true
```

All three conditions are required. **Clusters with replicas always use Rolling N+1**, even if ephemeral and purgeKeys is true.

### Rolling N+1: shard by shard, by replication and coordinated failover

A **shard** is a primary that owns slots plus the replicas that follow it. The upgrade never migrates slots. For each shard, a **reserve** of 1+R pods that already run the new template:

1. attaches as replicas of the shard's current primary (`CLUSTER REPLICATE`) and completes a full sync (`SyncingReplicas`);
2. receives the shard with a **coordinated** `CLUSTER FAILOVER` on its lowest ordinal (`FailingOver`): Redis pauses the old primary's clients and promotes the replica only once it processed the whole replication stream;
3. once the new primary has R synced replicas from the reserve, the shard's previous pods are freed (`RollingUpdate`): pods on the old revision are deleted (persistent ones are reset to pristine and shut down first, in one pipeline: `ResetToPristineAndShutdown`, #169, so that no client sees them as an empty primary that knows no other node before they are gone), pods already on the new revision are reset in place. They become the reserve of the next shard.

The first reserve is the extra pods (ordinals `P(1+R) .. P(1+R)+R`). The shard left on them is handed over the same way at the end (`ReleasingExtraNodes`) and `RemovingExtraNode` scales down. The extra pods are not reset before they go (#154): a reset pod is an empty primary that knows nothing, and while it is an endpoint of the headless Service (`publishNotReadyAddresses`) a client that refreshes its slot map from it fails a request with `CLUSTERDOWN`. They stay surplus replicas until they are deleted, the final membership healing forgets their entries, and a retained PVC keeps their state until the next operation reuses the ordinal and resets it first (`sanitizeExtraNodes`, `FindStaleScaleUpNodes`).

```
AddingExtraNode → [SyncingReplicas → FailingOver → RollingUpdate] × P → ReleasingExtraNodes → RemovingExtraNode
```

`status.substatus.upgradingPartition` counts down the shards still to upgrade (P-1..0). Robin defines the new substatus strings in `internal/upgrade` instead of importing them from the operator API, so it does not depend on an operator release that adds them. `DrainingNode` and `MovingLastSlots` are written only by Robin 0.2.x (slot-migration upgrade): this version stops on them, and on `RollingUpdate` without a record, instead of guessing.

### Roles come from the live topology, never from ordinals

Ordinals only identify pods and order the walk (the shard whose lowest ordinal is highest goes first, which on a canonical layout is primaries P-1..0). Never derive a role, a destination or a set of replicas from an ordinal formula: failovers, scale-ups (a new primary lands on a high ordinal) and pods recreated during the upgrade all break such formulas. That assumption was the root cause of #92.

### Step record: resumable after any restart

`internal/upgrade.Engine` keeps no state between reconciles. The progress lives in the ConfigMap `<cluster>-upgrade-state` (owned by the Redkey): config name and UID, phase (`Transfer`, `Recycle`, `Done`), final flag, step, and the **ordinals** of the source and destination pods. Every reconcile re-identifies, inside those sets, which pod owns the slots and which pods replicate it. Rules:

- Persist the record **before** the action that depends on it, in a single write. The substatus is a best-effort mirror written afterwards.
- Every action must be idempotent: deleting a pod only while it runs the old revision, resetting only a pod that is not clean, attaching only a pod that does not already replicate the owner.
- A record of another configuration is discarded. Without a record, a shard with more than R replicas means an interrupted transfer: block instead of guessing.
- The record is deleted when the upgrade reaches Ready.
- `Blocked` is only for a state that needs someone to act (an unknown phase, a shard with more than R replicas and no record, a shard of the step lost with replicas, two pods of the step that own **different** slots, a source that owns slots in a step without destination). A state that Redis resolves by itself is a `Wait` with its reason: two pods of the step that claim the **same** slots (`sameShardClaimed`, from the `SlotRanges` and `ConfigEpoch` of each pod's own view) are the two sides of a partition or a failover in progress, and the cluster gives the shard to the higher epoch when they can talk again (#152). The reconciler logs a block as a `WARN` in the cycle in which it begins and as an `ERROR` once, when it has lasted a minute (`upgradeBlockEscalation`, `noteUpgradeBlock`, counted from the cycle in which the upgrade became blocked whatever the reason is), and not in every cycle while it lasts (#204): a block can also be what a failover that completes after the step was recorded leaves for a moment (a partitioned primary failed over to its replica, run 50814242238), and the next snapshot plans another step, so an `ERROR` in the first cycle would page someone for a state that fixes itself in 5 s.
- The record lists the pods of the shard **as seen when the step opened**: a replica that was cut off or failing then is not in it. If the pods of the step are lost later and Redis promotes that replica, the shard is served by a pod outside the step and no pod of the step owns slots. `adoptOwner` handles it: a pod of the step that replicates a single owner outside the step shows who serves the shard, and the record gets that owner's shard as sources. Without it the planner waited for ever for a promotion nothing would do (#103).
- A shard with more than R replicas **outside the step in progress** has a surplus replica (typically a primary that was cut off when the step opened and came back as a replica of the pod that took its slots). It is not free and not a source, so no step would use it and the next step would wait for ever for free pods. `surplusAction` releases it before the next step is planned: `Recycle` when it runs the previous template, `Reset` when it runs the new one, protected by R synced replicas that stay (#107). Pods in the record are never surplus: the destination pods are attached to the source shard on purpose.
- A destination pod that replicates another shard than the one the step moves is **replaced in the record, not blocked on** (`replaceDestination`, #222). A fault right after the step attached its destinations (the primary of the source killed 0.2 s later in run 51188041946) leaves a destination following a master that is gone, and a replica cannot forget its master, so `forgetEverywhere` points it at the live primary with the fewest replicas (`pickPrimaryForReplica`, ties by node ID), whichever shard that is. The pod stays in that shard, where it may be the replica it needs; if the shard has one more than R, `surplusAction` releases one of them. The step takes a free pod that runs the new template, of the same kind (extra or regular), that is not a source or another destination, and without one it waits: the release of the surplus frees it. It works in the Transfer and in the Recycle phase. Without replicas `shardOwner` still resets it, since it holds nothing that is needed.

### Data-safety guards (executor)

Right before acting, the executor re-reads the pods' own state (`redis.SelfState`) and refuses to:

- reset or recycle a pod that owns slots;
- reset or recycle a pod of a shard unless its owner still owns slots and every protector is a synced replica of it (`master_link_status:up`, no sync in progress);
- fail over to a pod that is not a synced replica of the shard owner; `FORCE` and `TAKEOVER` are never used for a planned transfer;
- fail over to a pod, or reset or recycle a pod of a shard, while the target, the owner or a protector has the AOF enabled and has not written its data to it (`SelfState.Persisting`: an AOF rewrite in progress or scheduled, or a failed last rewrite). After a full sync Redis turns the AOF back on with a rewrite, and until it finishes the AOF on disk holds the data from before the sync: a crash restarts the pod in place, faster than `cluster-node-timeout`, with its slots and that data, and its replicas (the previous primary among them) resynchronize from it (#187, chaos run 50564347445). The planner waits for it (`waiting for pods [...] to write the shard to their AOF`), and so does the failover before a scale-down (`failOverToSurvivors`). A rewrite started by the growth of the AOF makes a pod wait as well, for its duration.

A source of the step that does not answer is the one exception to "re-read the pod's own state" (#146). In an ephemeral cluster the planner does not wait for it (`recycledWithoutAnswer`) when it runs the previous template, is not an extra pod nor a destination, and a destination pod already serves the shard: the coordinated failover is done and the step deletes that pod next. The other destination pods do not have to be synced replicas of the new owner yet: Redis can leave them following the old primary (chained), and only the planner attaches them to the new owner, which it cannot do while it waits; the pod is recycled after that, when `planRecycle` finds the destination complete and the executor's guard finds the protectors synced. The executor (`recycleWithoutAnswer`) then checks the shard as usual (owner and protectors) and asks the owner instead of the pod: the owner must not list the node at the pod's address as a primary with slots, and the cluster forgets the node under the ID the owner knows it by. A persistent cluster keeps waiting for such a pod, because recycling a persistent pod resets it first (its volume holds an identity and data that would come back), and the liveness probe restarts its Redis in place (#147). Any other pod that does not answer still blocks the step: one that is still the owner, a destination, or outside the step.

Membership healing during the upgrade (`healTopology` → `HealMembership`) runs only when every pod is up, but the promotion of the synced replica of a dead primary does not wait for that (#164): while a pod is not up the engine runs `PromoteReplicasOfDeadPrimaries` instead, which promotes with `TAKEOVER` the replica of every slot owner that the cluster flags `fail` and whose node is gone (not at a live pod's address, or another ID answers there), and forgets and meets nothing. Redis does not let a replica start another election until 2 × 2 × `cluster-node-timeout` after its last one, so a shard that loses its primary twice in a short while is not served until something promotes the replica, and the pod the healing waited for was often the one replacing that primary. Both go through `promoteReplicaOfDeadMaster`, which only considers replicas that completed their full sync and picks the highest offset, so a reserve pod still syncing is never promoted. A pod that was pointed at the dead primary and never connected to it is not a candidate either (#200): it is not loading anything (it is still connecting, or the primary died before the transfer started) and, as a former primary, it keeps an offset of its own history that beats the real replica's, which is how Robin promoted it and the real replicas resynchronized from it, losing the shard (run 50688103446). `ReplicaSyncedOffset` (`replicaSyncState`) treats a replica whose link is down and whose `master_link_down_since_seconds` is `-1` as not synced, the same condition under which Redis itself never elects a replica; a replica that lost its link reports the seconds that it has been down, and a connected one has no such field. The offsets of replicas with different replication histories are not comparable, so a replica that holds the data of another shard is not a candidate either (#211): one that was a synchronized replica of another primary and was pointed at the dead one a moment ago passes the checks above (it was connected, to the other primary, so `master_link_down_since_seconds` is not `-1`), and its offset, from the stream of the other shard, can beat the real replica's. Robin promoted it with `TAKEOVER`, the real replica resynchronized from it and flushed its copy, and the shard was served with the data of another one (run 51038707146, round 45 of the 4 h soak with replicas). `promoteReplicaOfDeadMaster` reads the replication IDs (`master_replid` and `master_replid2` of `INFO replication`, `Client.ReplicationIDs`) of the live primaries of the other shards (`otherShardsReplicationIDs`: the primaries that are not failing and are not the dead one) and drops every candidate that holds one of them: the nodes of a shard share an ID and the nodes of different shards share none, and a replica that was moved keeps the ID of the primary it had before until it copies the new one. **A primary that owns no slots counts too, with its current ID only (#235)**: a scale-down drains a primary and points its replica, which stays, at a kept primary that has no synced replica on a kept pod, and until that replica has synced it holds the data of the drained primary (still a primary, with no slots) with an offset from that stream that outranks the real replica of the kept shard; when the kept primary dies the takeover promoted it and the real replica flushed its copy (a soak with replicas on Kind lost a whole shard in its first round). Only the current ID (`master_replid`, the first of `ReplicationIDs`), because a node that was reset or recycled keeps the ID of the shard it left as `master_replid2`, and counting it would keep the real replicas of that shard from taking it over. A primary that cannot be read is skipped, so the check can miss a shard but never blocks a takeover. What it does not cover: a drained primary that Redis has already turned into a replica of the node that got its slots (it is no primary any more, so its stream is not read).

### Update Strategy: OnDelete + Manual Pod Deletion

The upgrade uses **OnDelete** StatefulSet update strategy (not RollingUpdate with partition), so no pod is recreated automatically when the template changes; the engine deletes only the pods it freed. `handleUpgradeScalingDown` restores `RollingUpdate` with partition=0 and only scales down once no extra pod owns slots.

### Recycle Decision: controller-revision-hash, not image

Whether a pod runs the new template is decided by comparing its `controller-revision-hash` label with the StatefulSet's `Status.UpdateRevision`, read only once the controller observed the latest generation (`GetStatefulSetUpdateRevisionObserved`). **Do not gate recycling on the container image alone** — any spec change (resources, labels, annotations, redisConfig, env, etc.) bumps the revision and must trigger a recycle.

### Scale-down respects the surviving ordinals

The StatefulSet shrink deletes the highest ordinals. `planScaleDown` keeps shards whose primary survives (`ordinal < targetTotal`) first, then shards with a surviving replica, which is promoted with a coordinated failover (`FailingOver`) before any drain. Every primary that is not kept gets weight 0 in the drain rebalance. Only pods the shrink deletes are forgotten and shut down; every other survivor becomes a replica. When fewer shards than the target can be kept that way (a no-replica cluster where a surviving ordinal came back empty and owns no slots), the plan keeps surviving primaries that own no slots, lowest ordinal first, and the drain moves the slots of the dropped primaries onto them (`--cluster-use-empty-masters`); it fails only when there is no empty survivor to take them (#116). In a cluster with replicas such a shard is not drained (#148): a change of replicas must not move slots, and the weighted rebalance of the drain also "balances" the kept primaries by single slots (run 50189930533 moved slot 0 to another shard). The empty survivor is attached as a replica of the shard's primary (`attaches`, substatus `AttachingReplicas`); the next pass sees a shard with a surviving replica and fails it over like any other, and `failOverToSurvivors` waits until that replica has finished its sync (`errReplicaNotSynced`). When no survivor is empty (run 50646392891, #195: after faults a shard of an ephemeral cluster can sit wholly on the removed ordinals), the pod that takes the shard is a surviving replica that its own shard does not need: `surplusReplicas` returns, highest ordinals first, the surviving replicas that the kept shards have beyond `replicasPerPrimary + 1` pods, never the one that a shard whose primary is on a removed ordinal is failed over to. Empty primaries come first, since they hold nothing that a shard needs; the plan fails only when neither exists. The shard that is handed over has no replica until `setReplicas` re-points one after the shrink, as with an empty survivor. A cluster without replicas still drains onto the empty survivor: a replica there could take the shard over by itself while its primary is cut off, losing what the primary acknowledged meanwhile (#130). The shards past the target are always drained.

A scale-down is complete only when no node but a kept one owns slots, which is decided from the cluster view and not from how many pods answered. The nodes that Robin works with are the pods that answer, without the ones being deleted (#132, #133), so a primary whose pod is deleted in the middle of its drain is not among them although it still owns slots and the StatefulSet, at its old size, recreates it. `onlyKeptNodesOwnSlots` reads the `CLUSTER NODES` of every kept node and, while some view gives slots to a node that is not kept or that is failing (`UnservedSlotOwners`), the removed nodes are not forgotten and the StatefulSet is not shrunk: the pod comes back and the next cycle drains it. Shrinking first left its slots on a node that never came back, for good on a persistent cluster without replicas, whose slot owners are never forgotten (#144). `cluster_state:ok` does not tell this: a node that has just gone away is not even `fail?` until `cluster-node-timeout` passes, and Redis never marks a node without an address as failing, so `verifyCluster` checks the owners of the slots too, for every operation that ends with it. The kept nodes are those on the ordinals below the target (`keptNodesAfterScaleDown`), never the first ones that answered.

The pods the shrink deletes are mostly replicas, and some are the only replica of a kept primary, so removing them takes a shard below `replicasPerPrimary` copies until the replacement is attached and synced; an ephemeral primary lost in that window takes its slots with it (#224: run 51421631852, a primary OOM-killed as `removeNodes` shut down its only replica, 103 control keys lost). `protectKeptShards` runs after the drain and before `removeNodes`: it attaches the kept replicas (`setReplicas`, which keeps each replica on the primary it follows while that has room) and waits until every kept primary has `replicasPerPrimary` synced replicas **on kept pods** (`PrimariesWithoutSyncedReplicas`: link up, not syncing, and not still writing the copy to its AOF, the conditions of `failOverToSurvivors`). The old replica protects the shard meanwhile. A replica whose primary is not among the nodes that answered is not removed either (`replicasOfUnknownPrimaries`): it may hold the only copy, and the healing of the next cycle takes the shard over with it. After the drain Redis can itself point the drained primary and its replicas at the node that received all of its slots (`sender_slots == migrated_our_slots`, which `cluster-allow-replica-migration no` does not prevent), so the roles are read again after the drain, not taken from the plan. The `setReplicas` after the shrink stays and is a no-op in the normal case.

### A former primary that is cut off still claims its slots (#267)

`RefreshInfo` reads what each node says about itself, and a primary that the cluster cannot reach does not learn that its replica was elected. Until it rejoins, two nodes claim the shard. `planScaleDown` keeps the shards with a surviving owner first, so the claim of the old one displaced the real owner when that was on a removed ordinal, and it was drained (run 53180440617); `classifyScaleUpNodes` would count it as an existing primary and attach replicas to it. `waitForFormerPrimary` makes both wait while the slots of a primary are all claimed by others with a higher `ConfigEpoch`, the one that Redis gives the slots to. It waits instead of planning around the node: nothing can be done with it meanwhile (`CLUSTER REPLICATE` refuses a node with slots), and Redis turns it into a replica as soon as it is reached. The upgrade planner already compares the epochs. Any new code that takes the owners from the nodes' own view needs the same check.

### Scale-up and replica attachment follow the same rule

Scale-up reads the cluster membership from the most complete `CLUSTER NODES` view among the nodes (`referenceView`), never from ordinal 0: a primary pod recreated empty is a cluster of one node until it is met again, and reading the membership from it classifies every other node as new, after which the flow forms the cluster from scratch. `setReplicas` decides with `planReplicaAssignments`, which keeps every replica on the primary it already follows while that primary has room and only places the others on primaries that are short. Pointing a replica that holds data at another primary (or at an empty node) wipes it with a full resynchronization, so an attach that assigns by position in a list destroys the only copy of a shard when a fault reshuffles the nodes. Both were found by the chaos soak (`test/chaos` in the operator repository) as data loss while replicas were added and a primary on ordinal 0 was deleted.

### Stale new pods are found from the pods that were in the cluster, never from ordinal 0

`sanitizeScaleUpNodes` and `sanitizeExtraNodes` reset a new pod that remounted a retained PVC and came up with a stale identity (`CLUSTER RESET HARD`, which drops its slots and its data). Whether a pod is a member is read from the union of the `CLUSTER NODES` of the pods that were in the cluster before the operation (`getClusterMembership`, which also tells whether the cluster is formed), and only the pods the operation added can be reset (`FindStaleScaleUpNodes`; the previous total comes from the previous config, `totalNodes(previous)`). A single view is not enough, and ordinal 0 least of all: a pod recreated empty is a cluster of one node until the gossip reaches it, and it can already own slots (`recoverOrphanSlots` gives it those of the lost primary), which satisfies the guard "the cluster is formed". Read from it, every live primary and the new one that already received slots looked stale and were reset with all their data (found by the ephemeral soak without replicas, redkey-robin#121). A node that any of the pods that were in the cluster lists is a member, with or without data, and is never reset. Not being listed does not make a pod stale either: the pass after Robin met the extra pods of an upgrade, the gossip may not have reached the original pods, and an extra pod that knows its peers only because of that meet was reset (#151). `handleUpgradeScalingUp` records the IDs of the extra pods right before it meets them (`recordMetExtra`, in memory and per `RedkeyConfig` UID), and `sanitizeExtraNodes` keeps such a pod while it is an empty primary; one that holds slots, keys or a master to replicate is reset as before. A Robin that restarts in that window judges the pods as before, which only costs meeting an empty pod again.

### Slots of a node that does not serve them are not covered

`health.Report.SlotsCoveredOK` is true only when every slot is owned by exactly one primary that is not flagged `fail`, `fail?` or `noaddr` in the seed's view (`slotCoverage`); it is published as the `SlotsCovered` condition and `redkey_cluster_slots_covered_ok`. Checking only that every slot is assigned reported a cluster whose slots were on a deleted node as covered for three hours (#145): Redis keeps a failing node's slots assigned to it, `cluster_state` counts the slots of a node that is only suspected as served, and a node without an address is never marked as failing. Redis prints `fail?` for PFAIL; `pfail` does not appear in `CLUSTER NODES`. The report carries the slots that no primary owns (`UncoveredSlots`) and the owners that do not serve theirs (`UnservedOwners`, with whether their address is a pod of the cluster), and `slotsCoveredMessage` turns them into the condition message: stable between cycles (no times, `fail?` and `fail` alike), at most three owners, and, for an owner of a persistent cluster that is not a pod any more, how to bring it back, since Robin never forgets it. Slot coverage remediation still only assigns the slots that no primary owns, so a failing owner's slots are never handed to another node from here.

### A replica without its link is not redundancy

`health.Report.ReplicaLinksOK` is true only when every replica has `master_link_status:up`; it is part of `Healthy` and is published as the `ReplicasLinked` condition. `ReplicaSpreadOK` only checks that replicas are attached to the right primaries, so a replica that never connected, or that keeps following the IP of a previous pod of its primary, used to pass every check while the shard had a single copy (seen for more than 13 minutes with `Healthy=True`). `remediateReplicaLinks` re-attaches such a replica with `CLUSTER REPLICATE`, which makes Redis read the primary's current address: at once when the address it follows is not the one the cluster has for its primary, otherwise after the link has been down for `replicaLinkGrace`, at most once per `replicaRelinkRetry`. Re-attaching more often interrupts the replica's own reconnection, and a replica loading a full synchronization is never touched. `ReplicasLinked` mirrors an operator API constant that Robin defines on its own so it does not depend on an operator release.

### A node's own address in `CLUSTER NODES` is not reliable

A node restarted from its `nodes.conf` under another IP (a pod recreated on its PVC) keeps listing its old address for itself, and one that never learned its IP lists none, until a `CLUSTER MEET` reaches it; its peers show the right one. `Client.GetClusterNodes` therefore replaces the `IP` and `Addr` of the `myself` entry with the address the client dialled (`withSelfAddress`). Do not compare the `myself` entry with the live pod IPs by any other means: membership healing used to take its seed for a ghost, force-promote the replica of its shard (`TAKEOVER`) and forget it from the cluster, which on a persistent cluster after an upgrade left a scale-up unable to finish. Parse `CLUSTER NODES` output without going through `GetClusterNodes` only when the `myself` address does not matter.

### Membership healing reads every node, not only ordinal 0

A container restarted in the same pod keeps the pod's IP, and an ephemeral node loses `nodes.conf` (`dir /tmp`), so it comes back at the same address under a new node ID. When a peer reconnects to the old address and the reply carries another ID, Redis keeps the old ID but clears its address and flags it `noaddr` (the entry shows `:0@0`). A node without an address is never pinged, so it is never `pfail` or `fail`, and a replica only fails over a primary that is `fail`: the old ID keeps its slots and nothing ever takes them over. The restarted node's own view does not contain the old ID at all, so `HealMembership` seeded from ordinal 0 (the restarted pod) saw nothing to heal. `HealMembership` therefore reads `CLUSTER NODES` from every node (`mergeNodeViews`): the seed's view is still what the meet works from, but the entries to forget also include those other nodes list for pods that no live pod serves, and the whole merged topology is where the replicas of a primary are looked up. What the others say about a live pod (for instance that it is failing) is deliberately not used to forget it. A `noaddr` entry that owns slots is treated like the entry of a primary whose pod is gone (`isNoaddrSlotOwner`): its synchronized replica is promoted with `CLUSTER FAILOVER TAKEOVER` and the entry is forgotten on the next pass; an ephemeral cluster with no replica forgets it and re-covers its slots with `cluster fix`, a persistent one waits. A replica cannot forget its own master (`Can't forget my master!`), so as long as one still follows a node being forgotten (for instance a replica that was not synchronized, so it was not promoted) the views never agree and membership stays unhealthy: `forgetEverywhere` points those replicas at a live primary (`pickPrimaryForReplica`: the slot owner with the fewest replicas) and forgets the node from them afterwards, and replica-spread remediation fixes the distribution. Nodes are contacted at the port `CLUSTER NODES` lists (`clientAddress`), never assuming 6379. A node in confirmed `fail` whose IP is a live pod is the ghost of a recreated pod only if it does not answer with the ID of the entry: during a network partition the node is alive, keeps its ID and its data, and Redis clears the flag when it ends, so `answersAsEntry` (`CLUSTER MYID` at the address of the entry) keeps it from being forgotten; forgetting it would hide it from its peers, and a primary lost before it is met again would have no replica to promote, so its slots would be re-covered with `cluster fix` and its data discarded.

### Membership healing meets a node that any node does not list, not only one the seed does not list

`HealMembership` meets (from every in-cluster peer, `meetFromAllPeers`) each live pod that is missing from the cluster. The seed's view (`nodes[0]`, usually pod 0) is not enough to tell: a node always lists itself, so a node that every other node forgot (a persistent pod that came back with another IP, forgotten as stale) is "in the cluster" for the seed when it is the seed, and nothing would ever meet it again, while the other nodes ignore what an unknown node sends them. `mergeNodeViews` returns the view of every node and `podsUnknownToSomeNode` finds the live pods that some node of the cluster does not list; they are met like the ones the seed does not list (#109). A node that was not queried, or that lists no other node, is not a reader: it is not part of the cluster yet. A peer never meets itself.

A node that was reset lists only itself while the seed and the rest keep listing it, and no view says that it is cut off (#203): the promotion of a surplus replica to an empty primary (`remediatePrimaryDeficit`) is a `CLUSTER RESET SOFT` and a `CLUSTER MEET` in two steps, and when Robin stops between them nothing meets the node again, so `redis-cli --cluster rebalance` and `fix` refuse the cluster with `Nodes don't agree about configuration!` in every cycle (it kept a scale-up in `Configuring` for 22 minutes in run 50814209152). `isolatedMembers` finds the live pods that the seed lists and that list no other node, and `HealMembership` meets them from the other members **in every flow, `meetMissing` false included**: the scale-up does not meet a pod that is not in the cluster, because its rebalance would hand slots to a pod met without a role, but a pod that the seed lists is already part of the topology it works from. There must be another member to meet it from (the seed that lists nothing else is a cluster of one, and its pods are not in its view), and a node that did not answer is not isolated, only silent (#146).

### Membership healing leaves alone an entry whose node is alive under another address

A persistent pod restarted on its PVC keeps its node ID and gets a new IP, and its peers keep listing the old address, which is no pod, until they hear from it. That entry is not a ghost: forgetting it costs a re-meet (the `FORGET` blacklists the ID for 60 s on each node), and `promoteReplicaOfDeadMaster` would take the slots with `TAKEOVER` from a master that is alive, whose acknowledged writes the replica may not have. `liveNodeAddresses` reads the `myself` entry of every view (`Client.GetClusterNodes` puts the address the client dialled in it) and `HealMembership` skips every entry whose ID is alive under another address than the one the entry lists; meeting the pod at its address, which healing does when it is missing from a view, makes Redis update the entry of the known ID (#111). Ephemeral nodes are not affected: a recreated ephemeral pod has a new ID, so the old one is alive nowhere.

### The slots of a lost primary go to an empty primary, not to `cluster fix` (ephemeral clusters)

When `HealMembership` forgets a stale entry that owns slots (an ephemeral primary whose pod was recreated, with no replica to promote), `recoverOrphanSlots` gives its slots, as they were, to an empty primary of the cluster (a connected primary with no slots and no open slot, `emptyPrimaries`): the one on the pod where the lost node was last seen (`HealthReconciler.ordinals`, by node ID, which is lost when Robin restarts), which is its replacement, and otherwise the lowest ordinal that is left; in turn when there are fewer than lost primaries (`pickTarget`). It waits up to `ClusterMeetWait` for the replacement to show up in the seed's view and for the seed to see every slot covered, and only then runs `cluster fix`. `redis-cli --cluster fix` gives each slot that has no keys to a **random** primary, so left alone it spreads one shard over every pod in thousands of one-slot ranges, and during a Rolling N+1 upgrade of a cluster without replicas it makes the reserve and the pod being recycled own slots at the same time (`pods [a b] of the step in progress all own slots`, #119). Keep the recovery before the fix, and the fix as the fallback when there is no empty primary or an `ADDSLOTS` fails.

Without replicas the planner treats the states that these faults leave as a reason to start over, not to block (`planner.shardOwner`): no pod of the step owns slots (the shard was lost with its primary; `startStep(nil)`), two of them do (each owner is a shard on its own now), and a destination pod that follows another shard, which healing does when it points the temporary replica of a lost shard at a live primary to be able to forget the lost one (`pickPrimaryForReplica`): it is reset, and the next step attaches it again. With replicas it still waits for Redis to promote a replica, or blocks. What this does not cover is a state with no free pod, for instance every pod owning slots (the reserve got the slots of a lost primary that was not part of the step and the replacement pod also owns some): `startStep` then waits for a free pod and nothing frees one, because the upgrade does not migrate slots.

The slots are covered, and `cluster fix` is run, from the most complete view of the cluster (`bestViewIndex`), not from the seed of the healing (the first node of the list, usually pod 0) when another node knows more. A pod recreated empty is a cluster of one node until the gossip reaches it: `redis-cli --cluster fix` run through it hands every slot that its view lacks to the only primary it sees, itself, and once the others meet it the claims win against the live primaries with the lower `configEpoch`, whose slots, and keys, are gone without a migration (found by the ephemeral soak without replicas, redkey-robin#123: pod 1 with `configEpoch` 0 lost its slots to the recreated pod 0). When the replacement of the lost primary is not in the most complete view, which is the case in a scale-up (it does not meet nodes before classifying them), there is no empty primary to give the slots to and `cluster fix` covers them from that view, as it did before `recoverOrphanSlots`.

### A formation that finds its slots on a live node goes on, it does not insist on assigning them (#225)

`formCluster` (the initial formation and the fast-scaling path, which builds the cluster again from scratch in every cycle until it converges) assigns the slots of the ordinal primaries and treats `ERR Slot N is already busy` as a ghost: a node that was deleted in the middle of the formation lingers in the gossip table still claiming slots, so it forgets it through `healTopology` and retries. When the healing forgets nothing, no ghost owns those slots: a live node does. A fault in the middle of the fast-scaling formation can leave one pod with every slot (the other pod was lost, its slots were left to `cluster fix`, which gave them to the only owner) and the other as an empty primary, and the formation then asked the empty one for slots that the other owns for ever: 314 times in 18 minutes in run 51421631852, with the Redkey in `Configuring`. Without replicas the formation now goes on to `verifyCluster`: if the state is ok, every slot is covered and no owner is failing or foreign, the cluster is formed, and the health reconciler rebalances the slots once it is Ready (`balancedOK=false`), as it does for a cluster restored from persisted state (`clusterAlreadyFormed`). With replicas it keeps healing and retrying: the replicas are attached to the ordinal primaries, which here would not be the owners.

### A replica that is pointed at another primary is pointed with its failover off (#228)

`CLUSTER REPLICATE` does not drop the dataset of the node: it keeps it, and the replication offset of what it was (a replica of another shard, or a primary that was drained), until the full synchronization with the new primary has loaded, which a primary delays by `repl-diskless-sync-delay` (5 s). If that primary dies in the window, Redis ranks the replicas of its shard by replication offset, which means nothing across replication streams, and the one with the data of another shard can win: the real replicas then synchronize from it and flush their copy of the shard (run 51611749805, round 43 of the soak with replicas: `protectKeptShards` pointed a kept replica of shard B at the primary of shard A, just promoted; the soak killed it 5 s later; Redis elected the replica of B by offset, 59.8 M against 44.0 M, and the two replicas of A flushed 94 control keys). Robin cannot veto an election that Redis runs by itself, so every place that points a replica that is not a copy of the new primary's shard goes through `Client.ClusterReplicateGuarded`, which turns `cluster-replica-no-failover` on first when the node is a replica or has a replication offset (a node that never replicated nor was written to has nothing to protect, and the setting would only slow the failover of its shard): `setReplicas`, the attach of the scale-down, the replica spread and the empty-primary demotion of the health reconciler, and `moveReplicaAndForget`. A manual `CLUSTER FAILOVER`, coordinated or `TAKEOVER`, works with it on, and so does `promoteReplicaOfDeadMaster`. `Client.ReleaseFailover` turns it off again once the node is a primary or a replica whose link is up and is not synchronizing; `protectKeptShards` does it for the kept primaries and replicas on every pass, and `handleReady` does it on every cycle for every node that the health report lists as alive (`HealthReconciler.releaseFailover`, only in a cluster with replicas), which also repairs a setting left by a Robin that stopped in between. Primaries are asked too, not only replicas (#231): the attach of a scale-down hands the shard of a primary that goes away to a surplus replica that it points with the setting on and the next pass fails over, and the promoted node is a primary that carries it, which Redis publishes to every node as the `nofailover` flag (the topology check of the chaos framework rejects it). The setting is runtime-only, so a restarted pod has the default. The persistent cluster without replicas keeps its own use of the setting in the upgrade engine (`keepsPrimaryOnItsOwn`): the release of the health cycle runs in every cluster, with replicas or without them (the healing moves the replica of a forgotten node in both, #233), except in that one while a configuration is applied (`upgradeEngineOwnsFailoverSetting`). **The flags of `CLUSTER NODES` are compared whole, never with `strings.Contains`** (`hasAnyFlag`, `hasFailFlag`): `nofailover` contains "fail", and a substring match took the node that carries it for a failing one, so the sweep skipped it for good, `emptyPrimaries` and `pickPrimaryForReplica` left it out and `clusterMigrationTasks` did not read its tasks (run 52144523785: four jobs failed with `slave,nofailover` for ten minutes). The live nodes of a report come from `liveNodeIPs`, which is tested with every flag a node can have; a test that shares the IP of a live node with the one under test proves nothing, because the sweep keys on the IP. A new place that points a replica at a primary uses `ClusterReplicateGuarded`, not `ClusterReplicate`, unless the node is a brand-new one or it is re-attached to the primary it already follows (`remediateReplicaLinks`), and the upgrade engine's destinations are reset before they are attached.

### A replica is moved, reset or given up for what it holds, never for its place in a list (#237)

A primary with more followers than it needs keeps the ones that hold a complete copy (link up, not synchronizing), because the one that is pointed at another primary gets its data replaced: `setReplicas` orders the followers of such a primary with `syncedFollowersFirst`, and the replica spread takes them from `syncedReplicasLast`. `remediatePrimaryDeficit`, which resets surplus replicas into empty primaries, takes them one at a time from the shard that has the most above `replicasPerPrimary` (`pickSurplusReplicas`), not the first ones of the cluster, which could be the only replica of a shard; a replica of a primary that is not in the view goes last, because that primary may be a slot owner without an address. The nodes are only asked when there is something to choose, in parallel and with a deadline (`probeEach`); a node that does not answer holds no copy for this purpose.

`promoteReplicaOfDeadMaster` tells "no replica holds a copy" (`takeoverNone`) from "a replica did not say" (`takeoverUnverified`: no answer in time, flagged `fail` but answering, or the takeover failed). On an ephemeral cluster the second one used to be taken for the first: the primary was forgotten, its replica was pointed at another primary or forgotten too (a replica that hangs is flagged `fail` a node timeout later), and the slots were covered empty with the only copy still in that replica. Now both entries are kept for up to `takeoverDeferral` (3 minutes, `takeoverDeferrals`, by primary ID, lost when Robin restarts), and the next cycles ask again. **A refused connection is not a missing answer** (`processGone`): the process ended, an ephemeral node that ended holds nothing, and the shard is covered at once, so the usual loss of a primary and its replica recovers as fast as before. The liveness probe restarts a hung Redis after about a minute and its pod is replaced, which ends the wait earlier. A persistent cluster never forgets a slot owner and is not affected.

### A node is checked again right before it is removed (#246)

The plan of a scale-down is made from the roles of one instant, and `removeNodes` runs after it: the primary of a replica to remove can die in between, and Redis elects that replica. Forgetting and shutting down a primary with slots takes them out of the cluster, and an ephemeral cluster then has no copy of them. So `removeNodes` turns `cluster-replica-no-failover` on in every node to remove before removing any (`holdElections`: after the `CONFIG SET` answers, Redis does not start or finish an automatic election on that node), and before each removal `checkRemovable` asks the node itself that it is not a primary with slots, and the kept nodes that they all answer and that only kept, healthy nodes own slots. It stops at the first node that fails, turns the setting off again (`releaseSyncedNodes`) and the next cycle plans from what the cluster is then: the planner moves a shard that a removed ordinal took over back with a coordinated failover. Each `CLUSTER FORGET` goes to the kept nodes in parallel and with a deadline, so that a dead node does not stretch the window.

A node that forgot a primary shows its replicas as `slave -`, while each of those replicas still says which primary it follows in its own `myself` line. `mergeViews` takes that line for the primary of a replica that nothing else gives one: without it, `promoteReplicaOfDeadMaster` found no replica, the slots were given up and `forgetEverywhere` moved the replica to another primary, flushing the only copy (run 52414369431, `soak-replicas-ephemeral`, 107 control keys).

### A shard may have a new primary by the time Robin acts on it (#260)

The healing reads the views once and then asks the nodes, and each one that does not answer costs up to `membershipPeerOpTimeout` (3 s; the question of `keepStaleNode` to a dead primary is one of them). Redis elects a replica meanwhile. With the first views that replica still follows the dead primary, so `promoteReplicaOfDeadMaster` discarded it as one with no complete copy and the slots were given up (26 times in the 4 h soak of run 52861612376, with no loss, because `recoverOrphanSlots` reads the view again), or it promoted **another** replica of the shard over the new primary. `takeShardOver` asks the live nodes for the slots that they own themselves (`takenOver`), before the promotion and again when nothing was promoted: slots owned with a higher config epoch than the one of the dead node are taken, and the entry is left for the next cycle, which forgets it without slots. Only what a node says about itself counts, and only with a higher epoch: a node that comes back with an old `nodes.conf` claims its slots too. Do not call `promoteReplicaOfDeadMaster` directly. For the same reason `mergeViews` takes the epoch along with the slots of another view: `CLUSTER NODES` gives a replica the epoch of its primary. So `Giving up the slots` in a log means that nobody owned them at that moment.

### The empty primaries that stay need replicas too (#263)

`remediateExcessPrimaries` demotes the surplus empty primaries in two steps: to the slot owners that miss a replica first, and then to the empty primaries that stay, which are `desiredPrimaries - slot owners` of the rest (the ones that already have replicas, if any). With as many nodes as the topology needs there is always a primary that misses a replica, so the gate of `finishScaling` and of the upgrades (`ensureReplicaTopology`) converges; looking only at the slot owners it did not, for ever. The slots are balanced over the empty ones afterwards, by the health checks. A primary that is flagged as failing or disconnected is neither demoted nor followed: the error would cut the rest of the cycle, and a replica of it would copy nothing.

### A node with a split role, and a primary that is not serving but answers (#256)

Redis (8.10) can leave a replica as a **primary for the cluster that still replicates**: it processes a message of its former primary saying that it follows it, when it has already become a replica of a third node, and `clusterSetNodeAsMaster` changes its role without `replicationUnsetMaster`. `CLUSTER NODES` then says `myself,master` with no slots and `INFO replication` says `role:slave`, and nothing ends it: `CLUSTER RESET` refuses a primary with keys, `FLUSHALL` a read-only replica, `CLUSTER REPLICATE` a node with keys, and a reset of an empty one leaves it replicating. A rolling upgrade that recycles it retries the reset until it times out. `resetSplitRoles` (`split_role.go`), which every `HealMembership` runs, empties such a slotless node in place (`Client.ResetSplitRole`: `replica-read-only no`, then `MULTI` of `FLUSHALL`, `CLUSTER REPLICATE` of any primary, `CLUSTER RESET SOFT`, `FLUSHALL`). The reset has to come in the same transaction: after `CLUSTER REPLICATE` alone, Redis resumes the replication from its cached offset and the node is a replica that lost its keys. A node whose link is down may hold the only copy of its data and is left alone until every slot is served.

What caused it was Robin taking over a shard that was being handed over: a deleted pod is not a serving pod, so its primary looked stale, and Robin promoted one replica while the `preStop` hook promoted another. `keepStaleNode` leaves a slot owner that is not at a serving pod's address and still answers with its own ID; once it stops answering it is handled as any stale entry.

### A container restarted in place must not start Redis again (ephemeral clusters)

An ephemeral node keeps `nodes.conf` and its data in the container (`dir /tmp`, no persistence). When the container is restarted in the same pod (a crash, an OOM kill, a failed liveness probe) the pod keeps its IP and the node comes back under a new ID with no data, at the address its replica is connected to. The replica reconnects, the new node answers as a primary, and after `repl-diskless-sync-delay` (5 s) the replica flushes its copy of the shard: Robin cannot promote it in time (#99). The Redis container of an ephemeral cluster in cluster mode therefore starts through `RestartGuardScript`: the first start records `/run/redkey/started` in an `emptyDir` (on disk: a memory one would not survive a node reboot) and `exec`s `redis-server`; any later start in the same pod exits with 78 without starting Redis. Without Redis listening the node fails like any lost pod, Redis promotes its replica with its data, and `RecreateRestartedPods` (every reconcile cycle, except in maintenance or when scaling to zero) deletes, with a UID precondition, the pods that carry the `redkey.inditex.dev/restart-guard` annotation and whose `redis` container has `restartCount > 0`. Rules: never delete a pod without the annotation (it was created before the guard and its container restarted Redis), keep the guard out of persistent and standalone clusters (they keep their identity and data in the PVC), keep the annotation when `spec.override.statefulSet` is applied (`applyStatefulSetOverride` restores it: with the entrypoint alone the container never starts Redis again and Robin does not recreate the pod, #242), and remember the Redis image must provide `/bin/sh`. The template only changes when a config change goes through `UpdateStatefulSetTemplate`, so existing clusters get the guard on their next template update. An operation that restarts a container on purpose does not exist: pods are recycled by deletion.

### The liveness of Redis is a PING, and any reply is alive

The liveness probe of the Redis container (`LivenessScript`, `createLivenessProbe`) runs `redis-cli -h 127.0.0.1 -p 6379 PING` bounded to 4 s, with period 10 s, timeout 5 s and 6 failures. A `tcpSocket` probe does not see a Redis whose event loop is blocked: the kernel completes the connections until the listen backlog is full, which took 16 minutes in #147 while a rolling upgrade waited for that pod. Any reply is alive, errors included: `NOAUTH` (the probe has no password, and must not need one), `LOADING` (a persistent node loading a large dataset), `MASTERDOWN`, `BUSY` (a long script). redis-cli exits with 0 on any reply, errors included (only `-e` changes that), and the probe recognises a failure by its output (empty, `Could not connect…`, `Error:…`), never by the exit code alone, so a client that exits otherwise on an error reply does not restart a live Redis. Without `redis-cli` the probe passes (it cannot check), and without `timeout` the kubelet bounds it. When the probe restarts the container of an ephemeral node the restart guard keeps Redis down and Robin recreates the pod; a persistent node restarts in place with its identity. The readiness probe is `tcpSocket`, unless `spec.availability.readiness` replaces it (below). An override that gives a probe a handler replaces the generated handler (`replaceOverriddenProbeHandlers`), because the strategic merge would keep both and a probe with two handlers is invalid. Do not lower the thresholds without a reason: a fork or a long command can block Redis for seconds, and a restart of a primary costs a failover.

### A primary hands its shard over before it stops (#215)

With `spec.availability.failoverOnShutdown` and replicas (`FailsOverOnShutdown`), the `redis` container has a `preStop` hook (`FailoverOnShutdownScript`) and the pod `terminationGracePeriodSeconds: 60`; an override can change both (`replacePreStopHandler` keeps one handler). Redis 8 does not hand a shard over on `SIGTERM` (redis/redis#15277), so without it a drained primary costs its clients about 5 s of errors. A primary that owns slots sends a manual `CLUSTER FAILOVER` to its `online` replica with the highest offset, waits up to 6 s to be a replica and lingers 2 s so that its clients get `MOVED`. **Before the failover it waits, up to 5 s, until the node is not the source of a running slot migration (#258)**: Redis (8.10 to `unstable`) cancels the migrations of a node that gets a manual failover, also one that already sent `STREAM-EOF`, and when the news that the destination took the slots arrives it deletes their keys with the replication paused and crashes (`server.c:3750`, run 52733609468). `CLUSTER MIGRATION CANCEL` does not avoid it. The wait looks at every running migration, not only at the ones in handoff, because one can get there between the check and the failover; a longer one is left to Redis, and the slots are checked again after the wait. The coordinated failovers of Robin do not wait: its loop is single, so none starts while its own rebalance runs, and the crash has not been seen there (a task that outlives its `redis-cli` could still cause it). Rules of the script: it always exits 0 and every step is bounded, because a hook that hangs only delays the pod until it is killed; do not ask for equal offsets, which under writes is almost never true: the manual failover pauses the primary and waits for the replica; it works on a replica with `cluster-replica-no-failover` (#228); compare `CLUSTER NODES` flags whole (#233); read the password from `/conf/redis.conf` into `REDISCLI_AUTH`, not on the command line, so a rotation that has not reached the file gives `NOAUTH` and the pod stops as without the hook; a replica that stops too (every pod at once, as in a scale to 0) is not waited for. Its output goes to `/proc/1/fd/1`, so it shows in the logs of the container. **The option changes the pod template only in a cluster with replicas**: `detectKubernetesChanges` compares `FailsOverOnShutdown` only when the target has replicas. A cluster that goes to 0 replicas keeps the hook, which does nothing there: removing it would ask for an upgrade, which without replicas is the Fast Upgrade and deletes every key of an ephemeral cluster.

### A replica is pointed at a primary on another node when it can be (#217)

Every place that chooses which primary a replica follows prefers one on another Kubernetes node (`placements`, the pods' `spec.nodeName` by IP, from `GetPodPlacements`; no new permissions, and no zones, which would need a `ClusterRole` to read `Node` objects): `planReplicaAssignments` (creation and scaling), the replica spread and the demotion of empty primaries of the health reconciler. It is a preference, never a requirement, and without node information the choice is the one of before. `matchApart` pairs as many replicas as possible with a primary on another node: taking them one by one can leave the last one only the primary of its own node. **The copy goes before the node** (#237): which followers stay is decided first by whether they hold a complete copy, and only among equals by their node (`syncedFollowersFirst`, and `sharedNodeFirst` before `syncedReplicasLast`); which replicas move is decided before, and the node only decides where. **A replica that follows a primary with room is never moved because of its node**, since that replaces its data. The Rolling N+1 upgrade is out of this: its pairs come from the ordinals. What the placement cannot fix is reported in the `NodePlacement` condition of the `RedkeyConfig` (`setPlacementCondition`, the operator mirrors it onto the Redkey) and logged when it changes: the shards with every copy on one node, and the nodes that hold so many primaries with slots that the others are not a majority, which cannot then elect any replica. It is not part of `Healthy`: nothing is broken until a node is lost.

### The cluster-aware readiness is global, and its mode is changed in place (#216)

With `spec.availability.readiness` and replicas (`ReadinessProbeEnabled`), the readiness probe is `ReadinessScript` (period 3 s, one failure is enough). It reads `mode` and `replicas` from the `<cluster>-availability` ConfigMap (`ReconcileAvailability`, mounted as a directory, not a `subPath`, so the kubelet updates it), so changing between `clusterAware` and `tcp`, or `replicasPerPrimary`, restarts no pod: `detectInPlaceChanges`. `tcp` only checks that Redis answers, and is the way out of a blocked drain; editing the ConfigMap by hand does not work, Robin restores it. Like any change of the Redkey it is applied by its `RedkeyConfig`, in order: with an operation in progress it waits for it to finish (the forced mark only replaces an upgrade that has not moved data; deleting the PDB is the other way out, and Robin does not recreate it until `spec.pdb` changes or an operation reconciles it). `clusterAware`, also without the files, is Ready only when `CLUSTER INFO` is ok with every slot assigned, **every** primary with slots has `replicas` connected replicas without `fail`, `fail?`, `noaddr` or `handshake`, and the node itself is synced (link up for a replica, enough `online` replicas for a primary with slots). It must be global: with `IfHealthyBudget` a pod that is not Ready can be evicted when it is the only one that is not healthy, so a probe of its own shard would let the last copy of a degraded shard be evicted. It asks only its own Redis, compares the flags whole (`nofailover` is not `fail`, #233), and does not check the balance nor use `redis-cli --cluster check`. Nothing of Robin waits for `Ready` (#213), which is why a strict probe blocks nothing but evictions. The ConfigMap is reconciled wherever the PDB is, is created only when a cluster has the probe and is then only updated: a cluster that no longer has it, or has no replicas, sets `tcp` instead of deleting it, since pods that still mount it would fall back to `clusterAware`. As with the failover hook, the template changes only in a cluster with replicas. It is deleted with the scale to zero.

### Deadlines bound every call to Redis, and a node that does not answer is not met

`redis.NewClient` sets `ContextTimeoutEnabled`: without it go-redis ignores the deadline of the context and waits for `ReadTimeout` (10 s) on every attempt, so every operation that Robin bounds with `context.WithTimeout` (membership healing at `membershipPeerOpTimeout`, 3 s; health probes; migration reads) took 20 s or more against a Redis whose event loop is blocked, which accepts the connection and never answers (#146). Bound a call with the context, never rely on the client's timeouts, and size the deadline for the command. `upgrade.Inspect` bounds the state of each pod to `inspectTimeout` (5 s). Membership healing does not meet a node whose view it could not read (`meetMissingNodes`): it cannot take part in a handshake, and a meet reports a change, which ends the cycle before the operation in progress runs; with a hung pod that happened in every cycle until the liveness probe restarted it. The same goes for `CLUSTER FORGET` (#150): the upgrade engine (`forgetEverywhere`) and `forgetNodeFromAll` bound each call (`forgetTimeout`, `membershipPeerOpTimeout`), skip the pods that are being deleted (`GetServingPodAddresses`) and the ones that the step has already deleted (`Engine.deleted`: its snapshot still shows them as reachable), and an `Unknown node` reply (`redis.IsUnknownNode`: the peer had already forgotten it) is a success, not a warning; a replica of the node refuses (`redis.IsForgetMyMaster`) and is moved to a live primary, which is logged. `removeNodes` of a scale-down does not warn about that refusal either (#198): the kept replica of a removed primary is re-pointed by `setReplicas` right after the removal. `ShutdownSave` sends `SHUTDOWN SAVE` once, with no retries: Redis closes the connection, go-redis would retry on the EOF, and the retry finds the closed port and reports `connection refused` for a node that did shut down.

An address that does not answer costs one `DialTimeout` (5 s) per command (#265): go-redis dials `DialerRetries` times, five by default, and applies `DialTimeout` to each, so a `CLUSTER NODES` to a deleted pod took 25 s where the caller had no deadline. `clientOptions` sets it to one and retries in the dialer (`redialRefused`) only a refused connection, which fails at once and is what a Redis that is starting does; without those retries a node that listens 100 ms later would wait for `ConnectionBackOffSeconds`. Build every go-redis client from `clientOptions`.

### Connecting to a node does not wait for a pod that will not answer

Every operation that needs the nodes (`initNodes`, `initAllNodes`, `initNodesWithCount`) goes through `ClusterReconciler.initNode`, which retries the connection `ConnectionMaxRetries` times `ConnectionBackOffSeconds` apart (about 90 s by default) and, after every failed attempt, asks `kubernetes.WhyPodWillNotAnswer` whether the pod can still answer at that address: it is being deleted, was replaced (another IP) or no longer exists, or it is an ephemeral pod (restart guard) whose Redis container was restarted in place. If so the retries stop and the cycle fails, and the next one recreates the pod (`RecreateRestartedPods`, which runs at the start of every cycle) and goes on. It is needed because the pods are listed once, before the retries, and the kubelet reports a restart some time after the crash: a cycle that started right after it did not see it and waited the whole budget for a node that could never answer (redkey-robin#138; #132 was the same stall for a pod that was being deleted, which `GetServingPodAddresses` leaves out). A persistent pod is not on the list, because its container starts Redis again at the same address and the retries are what lets the node come back. Do not add another place that calls `Node.Init` without the check, and do not shorten `ConnectionMaxRetries` to hide this: the retries are right for the transient cases.

### Atomic slot migration (scaling only)

`redis-cli` 8.10+ uses atomic slot migration (`CLUSTER MIGRATION IMPORT`) for `--cluster rebalance/reshard` when every node runs Redis 8.4+. The task runs inside Redis and outlives `redis-cli`: a retry while it runs fails with `overlapping import exists`, and a task whose source dies re-resolves its source to the owner of the slots, so with a replica it completes against the promoted replica (see `test/integration/asm_rebalance_test.go`). The plain retry of `rebalanceWithRetry` is therefore enough while the slots have an owner that answers.

**A rebalance waits for a task that is still in progress (#175).** A task that a previous Robin started, or that an attempt cut short by its timeout left behind, keeps moving its slots, and a rebalance that asked a node to import an overlapping range was refused (`overlapping import exists`) on every attempt. `runRebalance` reads the tasks of the cluster first, within `rebalancePrecheckTimeout`, and does not start while one is not over and both of its ends are alive in the view of the seed: it returns `ErrMigrationsInProgress` (a `MigrationsInProgressError` that names the tasks), `rebalanceWithRetry` returns at once instead of spending its attempts, and the cycle logs it as a wait (INFO). A task with an end that is gone is left to the orphan sweep (#153), and when the tasks cannot be read in time the rebalance starts as before. The read is also the baseline of the stall watch (#142).

**A task whose source is gone for good is cancelled (#153).** Without a replica nothing takes the slots of a dead source over: Redis retries the import until the node comes back, and if it does, even hours later, the task completes and moves slots that no operation asked to move. In a chaos soak one was retried about 5900 times in three hours, and once connected to a pod of another namespace that had taken the IP (only the different internal secret stopped it). The state of such a task says little: against an address that no longer answers each retry waits for the connection to time out, so it is `connecting` most of the time and `failed` only in between (a sweep that waited for `failed` in a row never fired in Kind). What tells it apart is the node at its other end in the view of the node that reports it (`migrationPeerGone`): for an import, the node that owns its slots now, since the task takes its source from it (with a replica that is the promoted replica, so a failover never makes a task an orphan); for a migration, the node it migrates to. `OrphanMigrations` (`internal/reconciler/migration_orphans.go`) reads `CLUSTER MIGRATION STATUS ALL` and `CLUSTER NODES` of every pod at the start of every cycle (`sweepOrphanMigrations`) and cancels, on the node that reports it, every open task whose other end has been missing, failing or without an address for `orphanMigrationLimit` (2 min) in a row; a persistent pod that is restarted comes back well within it. Every rebalance runs inside a cycle, so the sweep never cancels a task of a `redis-cli` that is running, and an operation that needs the slots again creates a new task. Cancelling on the node that migrates the slots does not stop the node that imports them, which is why each node cancels the tasks it reports. `redis-cli` itself does not wait for such a task: it talks to the source and exits when it cannot.

**A migration that its destination lost is cancelled too (#207).** The node that imports a task is the one that retries it, and its tasks live in memory: a destination that restarts (a persistent pod comes back with its data and its node ID, not with its tasks) has none, so nothing retries the `migrate` task that its source keeps, which stays `failed` with `retries 0` and `end_time -1` for ever. `Terminal` takes a task that failed for one that is still running, so `migrationsBeforeRebalance` saw both ends alive in the view and refused every rebalance (`ErrMigrationsInProgress`, an INFO line per cycle, 308 of them in 16 minutes in the soak without replicas of run 50875555115, where the OOM kill of the destination at the second the task was created left it that way); it reproduces on Redis 8.10.2 with a `kill -9` of the destination in the middle of the transfer and a restart on the same directory. `Sweep` now reads every node first and judges a migration that failed against the tasks of its destination (`migrationLostByPeer`): when the destination is alive, answered and lists no task with its ID, the migration counts as lost, and it is cancelled on the source once it has been so for `orphanMigrationLimit` in a row, like the ones whose end is gone. Only a `migrate` in state `failed` is judged: an import retries by itself, a task in any other state is running, a task that the destination lists is left alone whatever its state, and a destination that did not answer says nothing.

**`redis-cli` can wait for a task that no node runs any more (#142).** It polls the task until both the target and the node it took for the source report `completed`, for up to an hour (`CLUSTER_MANAGER_ASM_MIGRATE_TIMEOUT` in redis-cli, with a heartbeat dot per second), and a node that does not know the task id counts as "not completed yet". The target resolves the source from the cluster topology when it imports, but `redis-cli` asks the source of the topology it read at the start: after a failover in between (a partition of the seed or of an owner), the node it asks is a replica that never knew the task, and it waits until Robin's rebalance timeout (600 s) with the whole reconcile loop blocked, so a crashed ephemeral pod waits ten minutes to be recreated. `Client.runRebalance` therefore watches the tasks (`watchRebalance`, `internal/redis/cluster_migration.go`): every 5 s it reads `CLUSTER MIGRATION STATUS ALL` on every primary that is not failing, and cancels `redis-cli` with `ErrRebalanceStalled` when it has run some task and none has started, run or finished for a minute (`stallDetector`; the state `failed` counts as running, because Redis retries it; a read that fails says nothing and is not activity, because the node that cannot answer is often the old primary that `redis-cli` is stuck asking, a replica loading its data). The retry that follows a failed attempt reads the topology again, and the second attempt takes seconds. A rebalance that moves data keeps its whole timeout while a task runs. It judges only the tasks that were not there when it started, and it is not started when the servers have no atomic slot migration (the baseline read fails). Do not shorten the rebalance timeout to hide this: it is the budget of a rebalance that works.

**A `redis-cli` command that runs in the reconcile loop is bounded (#220).** `redis-cli` has no connect timeout of its own, and `--cluster check` and `fix` connect to every node of the gossip table, including the ones that a fault has just killed or isolated: an address that drops the packets makes the connect wait for the kernel, about 127 s each. The loop is single, so an unbounded call holds the healing, the takeover and the upgrade for as long as it lasts (6 min 44 s at the end of a rolling upgrade in round 185 of run 51085161153, until the check returned and the upgrade missed its recovery bound). Run it with `context.WithTimeout(ctx, runtimeConfig.ClusterCommandTimeout())` (fix and check) or `RebalanceTimeout()` (rebalance, whose `0` means no bound on purpose), and treat the timeout as a retry, not as an error. The bound goes at the call, not in the `Client` wrapper, because the rebalance has its own.

### An operation that takes long is reported, never abandoned (`Progressing`)

Robin applies the `RedkeyConfig`s one at a time, and an `InProgress` one hides the ones behind it, so a configuration that cannot complete (an upgrade to an image that cannot be pulled) wedges the cluster. There is no timeout that fits a 20-shard upgrade with large datasets and a typo in an image tag, so Robin never abandons an operation because it takes long (redkey-robin#42). What it does is say it. At the end of every cycle `Reconciler.reportProgress` (`internal/reconciler/progress.go`) writes the positive condition `Progressing` on the configuration that is `InProgress`, which the operator mirrors onto the `Redkey`:

- `True`/`Progressing` while it moves forward; `False`/`NoProgress` with a message when it has not for the threshold: `spec.robinConfig.reconciler.noProgressThresholdSeconds` of that configuration, or the `--no-progress-threshold` flag (one hour by default) when it does not set it; 0 turns it off. `RuntimeConfig.NoProgressThresholdFor` resolves it from the `RobinConfig` of the configuration that `reportProgress` is reporting, and not from the last applied one that `applyRobinConfig` serves to the other settings, because it refers to the operation that is running: the update that triggers an upgrade can carry its threshold (redkey-operator#196). The message names the status and substatus, since when, the pods that are not Ready and why (`redis-cluster-6 (ImagePullBackOff)`), at most five, and what Robin waited for or was blocked by in its last cycle (#149): `Robin is waiting: pod 1 is not reachable`, `Robin is blocked: …` or `the last cycle of Robin failed: …`. The `ClusterReconciler` keeps it per cycle (`waitReason`, reset in `ReconcileCluster`): the upgrade engine's `Wait` and `Blocked`, the waits of the scale reconciler (`waitFor`, `retryLater`), or the error that ended the cycle (`Reconciler.reconcileCluster`). It has no times in it, so the message does not change while the reason does not.
- "Moves forward" is a change of the fingerprint of `progressFingerprint`: the status, the substatus, the partition, and the pods of the cluster with their UID, whether they are up and whether they are being deleted. A pod that restarted in place is not up for it, so a crash loop is not progress, and neither is a readiness that comes and goes (#213). A step of an upgrade changes the substatus, and a pod that is replaced changes the UID.
- The tracker (`internal/progress`) lives in memory. A restart of Robin does not hide a stall: the first observation of a configuration whose condition is `False` keeps it until the fingerprint changes. A configuration that is not `InProgress` has no `Progressing` condition (it is copied from one configuration to the next with the rest of the status), and the operator reports it as `True/Idle`.
- The condition is written only when it changes, so the message does not carry the time that has passed, and `ErrImagePull` and `ImagePullBackOff`, which the kubelet alternates, are one problem. The gauges `redkey_robin_config_progressing` (1, or 0 when stalled) and `redkey_robin_config_no_progress_seconds` are registered on the controller-runtime registry, not on the resettable one.
- It changes neither the phase, nor the status, nor what Robin does. The one hour of the default is longer than the slowest step of a healthy operation, for instance the synchronization of a shard with a large dataset, because being late costs little (an upgrade that cannot add its pods has moved no data) and a report that is early is a false alarm. A Redkey with large shards sets a longer threshold, and one that wants to see a bad image soon a shorter one. A threshold that changes while a configuration is stalled is evaluated again at the next cycle, and the configuration in progress keeps its own: a later change of the field waits behind it unless it is forced. `redkey_robin_config_no_progress_seconds` lets each fleet alert with its own criterion.

### A forced configuration replaces an upgrade that cannot start, and only that

A configuration marked with `redkey.inditex.dev/config-forced` (the operator sets it on the `RedkeyConfig` created for the change that the owner asked to force, redkey-operator#186) goes in front of the one that is `InProgress` (`replaceWithForcedConfig` in `internal/reconciler/config_forced.go`, called by `selectConfig` after the scale-to-zero look-ahead, which needs no mark). It is applied only when abandoning that one is safe, and the rule is narrow on purpose (`canAbandonUpgrade`):

- It is a Rolling N+1 upgrade (status `Upgrading`, not a fast upgrade) whose substatus is empty or `AddingExtraNode`, with no step recorded in `<cluster>-upgrade-state`, with the topology of the last applied configuration, a StatefulSet of the size of that configuration or with its extra pods, and the extra pods **not all up**. Robin meets the extra pods into the cluster only when every one of them is up, so while one is not nothing has changed in the cluster, only the ConfigMap, the pod template, the Service and the StatefulSet size.
- Robin then undoes that (`abandonUpgrade`): the ConfigMap, the pod template, the Service and the PodDisruptionBudget go back to what the last applied configuration says, the StatefulSet loses the extra pods, and the upgrade record is deleted. Every step is idempotent and it runs **before** the configurations are marked `Superseded`, so a failure in between is retried from the start. The template goes back to what the pods that serve already run, and that includes the `redkey.inditex.dev/config-checksum` annotation: it is read from the regular pods (`RegularPodsConfigChecksum`, the most common value) and removed from the template when they have none, which is the case of a cluster that was never upgraded, so that the `updateRevision` of the StatefulSet is the revision of the pods and `kubectl rollout status` does not see them as out of date (#155). `UpdateStatefulSetTemplate` removes the annotation when it is given an empty checksum. The forced configuration is then applied by the usual flow against the last applied one: a different image starts a new upgrade, the same image is applied at once, because the undo already left the cluster as it was.
- The `InProgress` configuration and the ones that have not started between it and the forced one are `Superseded`: each `RedkeyConfig` is a full snapshot of the desired state.
- In any other state (the upgrade has moved shards, its extra pods are up, it is a scale, a fast upgrade, the topology changed, there is nothing applied to go back to) the forced configuration waits, Robin logs it, and the `Progressing` message of the one in progress says why (`the forced configuration X cannot replace it because ...`). Extending the abandonment to more phases is done one by one, each with its test; none is decided by a timeout.

### A scale to zero whose lookahead did not finish (#160)

`selectConfig` jumps to a pending scale-to-zero config (`ApplyScaleToZeroLookahead`) by marking the configs before it `Superseded` and `startScaleToZero` then starts it, two writes that can fail between them (a conflict, a transient error of the API server). When the second one fails the next cycle finds nothing to supersede: the first config is terminal, so the scale-to-zero config is selected as any `Pending` one and, with no `Applied` config before it, it reaches `handleNew` as if the cluster had never been created. `handleNew` used to mark a config of 0 primaries `Applied` at once, which left the StatefulSet, the Service, the ConfigMap and the PDB of the superseded config alive on a Redkey that reports it is scaled to zero. It now checks `kubernetes.ClusterObjectsExist` first and, when any exists, moves the config to `ScalingToZero`, which deletes them (the PVCs follow `deletePVC`, as in every scale to zero) and marks it `Applied`. With nothing to delete a config of 0 primaries is `Applied` at once, as before. `handleReady` does nothing for a config of 0 primaries: there are no pods to check, and looking for them logged `no pods found for cluster health check` as an ERROR in every cycle until the operator removed Robin.

### Shutdown / Close Convention

Resources that own background goroutines or pooled Redis connections expose an idempotent `Close()` that the parent calls in a chain: `reconciler.Start` defers `clusterReconciler.Close()` → `healthReconciler.Close()` → `health.Checker.CloseAll()`. When adding a component that holds clients or goroutines, wire its `Close()` into this chain rather than relying on GC; `Close()` must be safe to call more than once.

### Testing the Upgrade

- `internal/upgrade/planner_test.go`: a topology simulator drives `Plan` to completion over canonical and non-canonical layouts (swapped roles, scaled-up primaries, R=0/1/2) and disruptions (pods deleted while syncing or right after a failover, shards failing over), checking after every step that each shard keeps a copy of its data.
- `test/integration/upgrade_engine_test.go`: the engine against real `redis-server` processes, with a new engine for every step (as a restarted Robin) and recreated pods on new ports.
- E2E in `../redkey-operator/test/e2e`: label `upgrade` (`upgrade_test.go`, `upgrade_swapped_roles_test.go`, `upgrade_disruptions_test.go`).

```shell
cd ../redkey-operator && make test-e2e LABEL='upgrade' TEST_PARALLEL_PROCESS=2
```

### Image Build & Load for E2E

```shell
make docker-build                           # builds localhost:5005/redkey-robin:<VERSION>
docker tag localhost:5005/redkey-robin:<VERSION> localhost:5005/redkey-robin:<VERSION>
docker push localhost:5005/redkey-robin:<VERSION>
```

The Kind cluster uses a local registry at `localhost:5005`. Both robin and operator images must be pushed there before E2E tests.

### Dependency management

- Use `go mod tidy` after adding or removing dependencies.
- Do not vendor dependencies; the project relies on the Go module cache.
- Preserve the local `replace github.com/inditextech/redkey-operator => ../redkey-operator` unless the repository layout is intentionally changed.

---

## In-Place Changes (Service override and PDB)

`spec.override.service` and `spec.pdb` are applied to the headless Service and the PodDisruptionBudget, never to the pod template, so a change of only those does not need an operation on the cluster (#81). Before, any difference in `Override` or `Pdb` was a `HasKubernetesChanges` and moved the cluster to `Upgrading`: a Rolling N+1 upgrade just to update Service metadata, and, in an ephemeral cluster with no replicas and `purgeKeysOnRebalance`, the Fast Upgrade, which deletes every pod and so every key.

- `DetectChanges` splits them: `override.statefulSet` stays a `HasKubernetesChanges` (it is part of the pod template), while `override.service` and `pdb` set `HasInPlaceChanges`. `HasAnyChange()` includes it; `RequiresClusterOperation()` does not (`OnlyInPlaceChanges()` is `HasInPlaceChanges` without an operation, auth and Robin changes aside).
- `DetermineStatusTransition` returns `""` for them, with or without Robin and auth changes. `handleConfigChange` (cluster) and `handleStandaloneConfigChange` call `applyInPlaceChanges` (`ReconcileService` and `ReconcilePDB`, which are idempotent) before marking the config `Applied` and keeping the previous status.
- With an operation, the Service and the PDB are applied by it: the upgrade reconciles them, and `finishScaling` does when a scale finishes (it marks the configuration `Applied` itself, so the post-scaling pass of `handleReady` does not run after a scale; that pass only retries a cluster whose first attempt to apply them failed). A standalone cluster that is `Ready` with the configuration still `InProgress` and only in-place changes left drives `handleStandaloneConfigChange` again, otherwise it would stay `InProgress` for ever.
- A PDB with neither `minAvailable` nor `maxUnavailable` allows **no** eviction (the disruption controller expects 0 pods), so `buildPDB` gives a cluster with replicas `maxUnavailable: 1` when no size is set (#214); without replicas it stays as it was. `unhealthyPodEvictionPolicy: IfHealthyBudget` is always set. A change of `replicasPerPrimary` updates the PDB through `finishScaling`; a PDB made by an older Robin gets the new values with the next configuration that reconciles it, not by itself.
- Related, not done: the Fast Upgrade could skip the pods that already run the update revision, so that a change that leaves the pod template alone never deletes pods.

### A scale that comes with other changes (#194)

A configuration can change the topology and the pod template or the Redis configuration at once (the image and the replicas of a `helm upgrade`, for instance). `DetermineStatusTransition` gives the scale priority and the scale only changes the size of the StatefulSet, so the rest is left. `finishScaling` used to mark the configuration `Applied` anyway, and the cluster was `Ready` with the new spec in its `Redkey` while its StatefulSet and pods ran the old template; the next configuration was compared with this one, so nothing ever fixed it.

- `finishScaling(ctx, config, previous, nodes, op)` compares `previous.Spec` (the configuration that the cluster ran before) with the one it finishes. If `remainingOperationStatus` says that something needs an operation (`HasKubernetesChanges` or `HasRedisConfigChanges`: `Upgrading`), it sets that status and leaves the configuration `InProgress`, and the upgrade applies the template, the ConfigMap, the Service and the PDB. It does so after `ensureReplicaTopology`, so the upgrade starts from the topology that was asked for. Without a change of that kind it is what it was: `Ready` and `Applied`.
- `previous` reaches it from `ReconcileCluster` (`handleScalingUp`, `handleScalingDown`, `completeShrunkScaleDown`). Fast scaling passes `nil`: it deletes and rebuilds the StatefulSet and the rest of the objects from the new configuration, so nothing is left.
- The post-scaling pass of `handleReady` (a Ready cluster with its configuration `InProgress`) uses the same `remainingOperationStatus`; it is where a configuration whose first attempt failed is retried.

## Auth Hot-Reload via CONFIG SET — Design Knowledge

Auth changes (requirepass/masterauth) are applied via hot-reload (CONFIG SET) instead of triggering a cluster operation. This section documents the design invariants.

### Change Detection Split

Auth changes are detected separately from other Redis config changes in `config_changes.go`:

```go
type ChangeReport struct {
    HasRedisConfigChanges bool  // RedisConfig, Version (triggers rolling upgrade)
    HasAuthChanges        bool  // Auth only (hot-reloaded, no cluster op)
    // ...
}
```

- `detectRedisConfigChanges()` now only checks `RedisConfig` and `Version` — NOT `Auth`
- `HasAuthChanges` is set directly in `DetectChanges()` via `previous.Auth != target.Auth`
- `RequiresClusterOperation()` does NOT include `HasAuthChanges` → auth-only never triggers an upgrade
- `HasAnyChange()` DOES include `HasAuthChanges` so the reconciler knows there is work to do

### Status Transition for Auth-Only

In `DetermineStatusTransition()`:
- Auth-only changes fall through to the final `return ""` (no transition needed)
- Auth + Robin: `OnlyRobinChanges()` returns `true` (also no transition)
- Auth + image/config: auth is applied via CONFIG SET first, then the normal transition proceeds

### applyAuthToAllNodes — Execution Order

In `cluster_reconciler.go`, `handleConfigChange()` applies auth BEFORE `DetermineStatusTransition()`:

1. If `HasAuthChanges`: call `applyAuthToAllNodes()` which performs CONFIG SET on ALL running pods
2. Then determine and execute status transition

`applyAuthToAllNodes()`:
1. Gets the new password from the target config's auth secret
2. Gets the old password from the previous config's auth secret (for connecting to existing nodes)
3. Iterates over all pod addresses via `GetPodAddresses`
4. For each pod: `CONFIG SET requirepass <new>` + `CONFIG SET masterauth <new>`
5. Updates the ConfigMap so restarted pods get the correct auth
6. Updates the runtime config's auth secret reference

### Why Auth Goes First

Auth is applied before the cluster operation to ensure:
- New pods created during scaling/upgrade use `buildRedisConf()` with the new auth
- All nodes share the same masterauth during the upgrade (critical for replica reconnections)
- `redis-cli -a <password> PING` false positive: `redis-cli -a <wrong> PING` returns PONG even with wrong password (AUTH error goes to stderr, PONG to stdout). The `CheckAuthRequired`/`CheckAuthDisabled` helpers in the e2e framework avoid this by NEVER using `-a` flag — they run `redis-cli PING` without any password.

### Key Flow for Combined Changes

```
Auth + Image change:
  1. applyAuthToAllNodes() → CONFIG SET on all nodes
  2. DetermineStatusTransition() → returns "Upgrading"
  3. handleUpgradeStart → rolling/fast upgrade proceeds with auth already set

Auth-only change:
  1. applyAuthToAllNodes() → CONFIG SET on all nodes
  2. DetermineStatusTransition() → returns ""
  3. Mark config as Applied, restore Ready status
  4. No pods are recycled, no cluster operation occurs
```

### E2E Test Pattern for Auth Verification

```go
// Correct — no false positive:
Expect(framework.CheckAuthRequired(namespace, pod)).To(BeTrue())
Expect(framework.CheckAuthDisabled(namespace, pod)).To(BeTrue())

// Potentially false positive — avoid for auth verification:
// framework.PingRedis(namespace, pod, wrongPassword) // returns PONG even on wrong pass
```

---

## Commit and PR Management

### Commit format

Follow the [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/) specification:

```text
<type>(<optional scope>): <short description>

[optional body]

[optional footers]
Signed-off-by: Name <email>
```

Common types: `feat`, `fix`, `docs`, `chore`, `refactor`, `test`, `ci`.

### Required commit properties

Every commit in a PR **must**:

1. Include a `Signed-off-by` trailer (`git commit -s`). This certifies agreement with the [CLA](./CLA.md).
2. Be GPG-signed with a verified key (`git commit -S`, or set `git config --local commit.gpgsign true`).
3. Use a verified email address associated with the GitHub account.

### Pull Request guidelines

- Open an issue before starting significant work and reference it in the PR (`Closes #<issue>`).
- Check existing issues and PRs to avoid duplicate work.
- Keep PRs focused; split unrelated changes into separate PRs.
- For every change, ensure `make lint` and `make test-all` pass locally before opening or updating a PR.
- Add or update tests for every code change.
- Document behaviour changes if they affect operator or runtime workflows.
- An automated check will validate commit signatures and CLA compliance on every PR.
