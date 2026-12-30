// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
)

const (
	// failoverCommandSeconds bounds each redis-cli call of the hook.
	failoverCommandSeconds = 3
	// failoverWaitSeconds is how long the hook waits for a replica to take the shard over. Redis abandons a manual
	// failover after 5 s.
	failoverWaitSeconds = 6
	// failoverLingerSeconds keeps Redis up after the handover, so that its clients are redirected with MOVED before
	// their connections are closed.
	failoverLingerSeconds = 2
	// failoverMigrationWaitSeconds is how long the hook waits for the slot migrations out of the node to end.
	failoverMigrationWaitSeconds = 5
	// failoverGracePeriodSeconds leaves time for the hook and then for the shutdown of Redis, which saves the data of
	// a persistent node.
	failoverGracePeriodSeconds = 60
)

// FailsOverOnShutdown reports whether the pods of a cluster hand their shard over to a replica before they stop:
// spec.availability.failoverOnShutdown of a cluster with replicas.
func FailsOverOnShutdown(spec redisv1.RedkeyConfigSpec) bool {
	return spec.Availability != nil && spec.Availability.FailoverOnShutdown &&
		!spec.IsStandalone() && spec.ReplicasPerPrimary > 0
}

// FailoverOnShutdownScript is the preStop hook of the Redis container. A primary that owns slots asks its replica with
// the highest offset for a CLUSTER FAILOVER and waits until it is a replica, so that its clients are redirected instead
// of losing their connections until the cluster notices that it is gone. The manual failover pauses the writes and
// waits for the replica to catch up, so it loses nothing, and it works with cluster-replica-no-failover on. In any
// other case, or when something fails, the hook ends and the pod stops as it would without it: it always exits 0 and
// every step is bounded.
//
// Before the failover it waits for the slot migrations out of the node to end: Redis crashes when a manual failover
// arrives after the last data of a migration and before the news that the other node took the slots
// (redkey-robin#258). Cancelling the migration does not avoid it. One that lasts longer than the wait is left to
// Redis, which cancels it.
func FailoverOnShutdownScript(port int, conf string) string {
	return fmt.Sprintf(`log() {
  { echo "failover-on-shutdown: $*" >/proc/1/fd/1; } 2>/dev/null
  echo "failover-on-shutdown: $*"
}
command -v redis-cli >/dev/null 2>&1 || { log "redis-cli is not in the image: not handing the shard over"; exit 0; }
t=""
command -v timeout >/dev/null 2>&1 && t="timeout %[2]d"
%[5]s
cli() { $t redis-cli "$@" </dev/null 2>/dev/null | tr -d '\r'; }
set -f

# CLUSTER NODES: id address flags primary ping pong epoch link-state slot...
owns_slots() {
  set -- $(cli -p %[1]d CLUSTER NODES | grep myself)
  [ $# -gt 8 ] || return 1
  case ",$3," in *,master,*) ;; *) return 1 ;; esac
  shift 8
  for s; do case "$s" in \[*) ;; *) return 0 ;; esac; done
  return 1
}
# CLUSTER MIGRATION STATUS: one line for each field and each value, "operation", "migrate", "state" and the state.
migrating() {
  cli -p %[1]d CLUSTER MIGRATION STATUS ALL | sed -n '/^operation$/{n;/^migrate$/{n;n;p;};}' |
    grep -qvE '^(completed|failed|canceled)$'
}
owns_slots || exit 0
if migrating; then
  log "waiting for the slot migrations of this node to end"
  i=0
  while migrating && [ $i -lt %[6]d ]; do
    sleep 0.2
    i=$((i + 1))
  done
  owns_slots || exit 0
fi

replicas=$(cli -p %[1]d INFO replication |
  sed -n 's/^slave[0-9]*:ip=\([^,]*\),port=\([0-9]*\),state=online,offset=\([0-9]*\).*/\3 \1 \2/p' | sort -rn)
[ -n "$replicas" ] || { log "no synced replica: not handing the shard over"; exit 0; }

while read -r offset ip rport; do
  log "asking the replica $ip:$rport to take the shard over"
  reply=$(cli -h "$ip" -p "$rport" CLUSTER FAILOVER)
  [ "$reply" = OK ] || { log "the replica $ip:$rport did not accept: ${reply:-no reply}"; continue; }
  i=0
  while [ $i -lt %[3]d ]; do
    sleep 1
    i=$((i + 1))
    role=$(cli -p %[1]d ROLE | head -n 1)
    [ -n "$role" ] || exit 0
    if [ "$role" = slave ]; then
      log "$ip:$rport took the shard over"
      sleep %[4]d
      exit 0
    fi
    # A replica that is stopping too, as when every pod of the cluster stops at once, is not waited for.
    cli -p %[1]d INFO replication | grep -q "ip=$ip,port=$rport,state=online" || break
  done
  log "the replica $ip:$rport did not take the shard over"
done <<EOF
$replicas
EOF
exit 0
`, port, failoverCommandSeconds, failoverWaitSeconds, failoverLingerSeconds, passwordFromConf(conf),
		failoverMigrationWaitSeconds*5)
}

// applyFailoverOnShutdown adds the preStop hook to the Redis container and gives the pod time to run it. An override
// can set another termination grace period.
func applyFailoverOnShutdown(sts *appsv1.StatefulSet) {
	pod := &sts.Spec.Template.Spec
	pod.Containers[0].Lifecycle = &corev1.Lifecycle{
		PreStop: &corev1.LifecycleHandler{
			Exec: &corev1.ExecAction{Command: []string{"sh", "-c", FailoverOnShutdownScript(RedisPort, "/conf/redis.conf")}},
		},
	}
	pod.TerminationGracePeriodSeconds = new(int64(failoverGracePeriodSeconds))
}
