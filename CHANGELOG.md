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
- A Rolling N+1 upgrade after a failover no longer loses the data of the swapped shard. The upgrade picks the node to drain, its replicas and the reshard destination by ordinal, but a failover (for example a Kubernetes node drain) leaves a replica ordinal serving the slots of its primary ordinal, and Robin never swapped the roles back: the upgrade skipped the reshard of that shard, reset or deleted the replica ordinal that held its data, and then stalled at partition 0 (#92).
  - Before starting, Robin brings the primaries back to ordinals 0..P-1 and their replicas to their ordinals with coordinated `CLUSTER FAILOVER` (no acknowledged write is lost; clients only get `MOVED` redirections) and `CLUSTER REPLICATE` on nodes without slots. It does the same, narrowed to the nodes it is about to act on, after a failover during the upgrade (including an ephemeral pod that rejoins as an empty primary after its replica took over), and again before the final replica rebalance. Clusters with `replicasPerPrimary: 0` are not affected.
  - When the layout cannot be restored safely (unreachable node, slot migration in progress, unexpected number of primaries serving slots), the upgrade waits and logs the reason.
  - The upgrade never resets, deletes, forgets or scales away a node that serves slots: a drained primary that serves slots again goes back to resharding, and the other cases wait and retry.
- A Rolling N+1 upgrade no longer stalls when a primary pod is recreated before its turn, for example by a Kubernetes node drain during the upgrade. The pod came back with the new template, so the upgrade did not recycle it and it stayed the replica of the reshard destination that Redis made it: its replicas could not be attached to it (`ERR I can only replicate a master, not a replica`) and, without replicas, the next reshard could not target it. Robin now resets such a node to an empty primary, as recycling it would (#92).
### Changed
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
