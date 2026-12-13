<!--
SPDX-FileCopyrightText: 2025 INDUSTRIA DE DISEÑO TEXTIL S.A. (INDITEX S.A.)

SPDX-License-Identifier: CC-BY-SA-4.0
-->

# Change Log

All notable changes to this project will be documented in this file.

Format is based on [Keep a Changelog](http://keepachangelog.com/).

## [Unreleased] - dd.mm.yyyy
### Added
- `redkey_node_slots_count` gauge with the number of hash slots owned by each node, excluding migration/import markers (#88).
### Fixed
- Rolling N+1 upgrades no longer lose data when the primaries are not on ordinals `0..P-1`, as happens after a failover or after scaling up primaries with replicas. The upgrade inferred roles from StatefulSet ordinals, so it skipped the shard's migration and recycled the pods that held its data. It now works shard by shard from the live topology: pods already running the new template replicate the shard's primary and take it over with a coordinated `CLUSTER FAILOVER`, so no slot is migrated, and only then are the shard's previous pods recycled. Progress is recorded in the `<cluster>-upgrade-state` ConfigMap, so the upgrade resumes the same step after Robin or any pod restarts (#92).
- Scale-down no longer deletes a primary that should be kept because it sits on an ordinal the StatefulSet shrink removes. Kept shards are moved first to surviving pods with a coordinated failover, and only pods the shrink deletes are removed from the cluster (#92).
- Membership healing no longer force-promotes (`CLUSTER FAILOVER TAKEOVER`) a replica that has not completed its full synchronization; it promotes the synced replica with the highest replication offset (#92).
- Scale-up no longer loses data when a primary is recreated empty while it runs. It read the cluster membership from ordinal 0, so an empty pod on that ordinal made it classify every other node as new, and it attached replicas by position in a list, pointing replicas that held data at an empty node. The membership now comes from the most complete cluster view among the nodes, and every replica stays on the primary it already follows while that primary has room (#94).
- A replica whose link to its primary is down is no longer reported as healthy. `Healthy` now includes it and a new `ReplicasLinked` condition exposes it. A replica that keeps following an address its primary no longer has (a persistent primary recreated with the same node ID and another IP) is re-attached with `CLUSTER REPLICATE`; before, it could stay without a copy of its shard indefinitely while `Healthy` stayed `True` (#95).
- Membership healing no longer takes its seed node for a ghost. A node restarted from its `nodes.conf` under another IP keeps listing its old address for itself, so healing forgot it from the cluster (or, if it owned slots and had a replica, force-promoted the replica over its shard) on every pass; on a persistent cluster after an upgrade this left a scale-up unable to finish. `GetClusterNodes` now reports the address the node is reached at for its own entry (#96).
- A shard no longer stays without a primary for good when the primary of an ephemeral cluster restarts in the same pod (a crash, an OOM kill of the Redis container). The container keeps its IP and loses `nodes.conf`, so the node comes back at the same address under a new ID; Redis keeps the old ID without an address (`noaddr`) and with its slots, never marks it as failing, and so its replica is never promoted. Membership healing read the cluster from ordinal 0, which for a restarted ordinal 0 is a new node that has never heard of the old ID, and it left `noaddr` entries that own slots alone. It now reads the entries to forget from every node, promotes the synchronized replica of such an entry with a `TAKEOVER` and forgets the entry afterwards (an ephemeral cluster with no replica forgets it and re-covers its slots), connects to a replica at the port the cluster lists for it instead of assuming 6379, and points a replica that still follows a forgotten node (and refuses to forget its own master, which kept the cluster view from converging) to a live primary first (#97).
- Membership healing no longer forgets a node that is only cut off from the other nodes (a network partition). It treated every node flagged `fail` whose IP is a live pod as the ghost of a recreated pod, but a partitioned node is alive, with its ID and its data: forgetting it took it out of the view of its peers, and if its primary was lost before it was met again nothing said it was that primary's replica, so the slot owner was forgotten and its slots re-covered with `cluster fix`, which discarded the data of the shard and, during an upgrade, left the slots spread over more primaries than there are shards and the upgrade blocked. Before forgetting such an entry Robin now asks the node at its address for its ID (`CLUSTER MYID`): when it is the ID of the entry the node is left alone and Redis clears the flag when the partition ends; a recreated pod answers with another ID, or does not answer, and is forgotten as before (#101).
- A Rolling N+1 upgrade no longer waits for ever when the shard it is moving ends up served by a pod outside the step in progress. The step records the pods of the shard when it opens, so a replica that was cut off or failing then is missing from it; if the pods of the step are lost afterwards (the new primary is deleted while the old one is recycled) and Redis promotes that replica, no pod of the step owned slots and the planner waited for a promotion that would not happen (`no pod of the shard being upgraded … owns slots; waiting for Redis to promote one of its replicas`). A pod of the step that replicates an owner outside it now shows who serves the shard, and the record gets that owner's shard as sources (#103).
### Changed
- **Breaking:** Rolling N+1 substatus values are now `AddingExtraNode`, `SyncingReplicas`, `FailingOver`, `RollingUpdate`, `ReleasingExtraNodes` and `RemovingExtraNode`; `DrainingNode` and `MovingLastSlots` are no longer written. `status.substatus.upgradingPartition` counts down the shards still to upgrade. An upgrade started by Robin 0.2.x is not resumed: finish it with that version before updating Robin (#92).
- Apply the effective `deletePVC` policy only on scale-down, including scale to zero. StatefulSets retain PVCs on deletion so the Redkey operator can apply the separate CR deletion policy (#90).
- **Breaking:** Remove the raw `slots` label from `redkey_nodes_metrics` to prevent fragmented ownership from exceeding metrics-backend label limits. The metadata metric keeps its timestamp value and remaining labels; consumers needing per-node slot counts should use `redkey_node_slots_count` (#88).

## [0.2.2] - 26.10.2026
### Changed
- **Breaking:** Robin no longer forces `appendonly yes` on persistent (`ephemeral: false`) clusters. Persistence is now owned by exactly one layer: Robin keeps writing `appendonly no` + `save ""` for ephemeral clusters, while persistent clusters get no `appendonly`/`save` directive from Robin and take them from `spec.config`. When `spec.config` sets none, the Redis defaults apply (AOF off, RDB with the default save points `3600 1 300 100 60 10000`). This also stops the generated `redis.conf` from repeating directives that clients such as the Helm chart already set explicitly (#77).
  - Already deployed clusters are not changed by upgrading Robin: the ConfigMap is only regenerated when the Redkey changes (config, image, resources, labels, etc., applied through the upgrade flow that recycles the pods), when scaling up from zero, or on a password rotation. In cluster mode the upgrade migrates the slots before recycling each node, so no data is lost. In standalone mode the restarted pod reloads the `dump.rdb` written at shutdown, unless `spec.config` sets `save ""`, in which case it starts empty.
  - A password rotation rewrites the ConfigMap without recycling the pods, so the change applies on the next pod restart; after a crash, writes since the last RDB snapshot are lost.
  - Migration: add `appendonly yes` (and `save ...` if needed) to `spec.config` of persistent clusters to keep AOF, ideally in the same Redkey change that first runs with this Robin version.
  - Deployments using the Redkey Helm chart are not affected: the chart already renders explicit `save`/`appendonly` directives, which overrode Robin's line.

## [0.2.1] - 22.10.2026
### Added
- `redkey_robin_build_info` gauge (value 1, labels `version` and `go_version`) on the metrics endpoint, a `--version` flag, the version in the startup log, and `redkey-robin/<version>` as the Kubernetes client `User-Agent`.
- Go native fuzz tests for the Redis output parsers (slot ranges, `CLUSTER NODES`, `--cluster check`), plus a `make fuzz` target.
- Scale-to-zero lookahead: when a later pending `RedkeyConfig` targets `primaries: 0`, Robin jumps straight to the last such config and marks the intermediate ones as `Superseded`, regardless of `skipIfSuperseded`. A wedged `InProgress` config (e.g. an upgrade to an invalid image) is also superseded when scaling to zero discards the cluster data (ephemeral cluster or `deletePVC: true`); storage clusters that keep their PVCs wait for the `InProgress` operation to finish, so they can be restored when scaling back up from zero (#41, partially mitigates #42).
- Integration specs against real `redis-server` processes in the Ginkgo integration suite (label `redis`), plus a `make redis` target that builds `redis-server`/`redis-cli` at `REDIS_CLIENT_VERSION` into `bin/` (required by `make test-integration`).
### Fixed
- The image build's `-ldflags -X main.version` was a silent no-op because `main.version` was not declared; the version is now injected (also by `make build` and `make run`) and plain `go build` falls back to `dev`.
- A second Rolling N+1 upgrade on a persistent cluster with `deletePVC: false` no longer stalls forever. The extra (N+1) pods remount the PVCs retained from the previous upgrade, whose `nodes.conf` left the extra primary as a replica of node 0; Robin now resets such stale pods to pristine empty masters before meeting them (recovering clusters already stuck), and leaves the extra pods pristine at the end of every upgrade.
- Scale-up of a persistent cluster with `deletePVC: false` resets re-created pods that remount a PVC retained by an earlier scale-down, instead of integrating them under their stale identity.
- Recycling a drained node during a Rolling N+1 upgrade on a persistent cluster no longer lets the restarted pod reload stale keys from the AOF and claim their slots: the dataset is flushed again after `CLUSTER RESET HARD`, when Redis had demoted the drained node to a replica.
- Slot range parsing rejects slots outside `0-16383`, and `CountSlotsFromRanges` ignores malformed tokens instead of returning negative or inflated counts. The checks that protect slot owners from `CLUSTER FORGET` now treat any unparseable slot entry as ownership (#62).
- Bump `golang.org/x/net` to v0.61.0 to fix HTTP/2 vulnerabilities GO-2026-6603, GO-2026-6610, GO-2026-6611, GO-2026-6612 and GO-2026-6617.
### Changed
- Bump Go to 1.27.2, controller-runtime to v0.25.2, `k8s.io/*` to v0.37.1, go-redis to v9.23.0 and the remaining direct dependencies to their latest versions.
- Bump golangci-lint to v2.14.0 and add a `.golangci.yml` aligned with Redkey Operator.
- Bump the bundled `redis-cli` to 8.10.2.
- Pin envtest to Kubernetes 1.33 (production target).
### Removed
- Unused `redis.ParseOpenSlots` helper and its fuzz target.
