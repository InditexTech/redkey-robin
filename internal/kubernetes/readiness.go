// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"context"
	"fmt"
	"reflect"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
)

const (
	availabilityVolume = "availability"
	availabilityDir    = "/availability"
	// Keys of the availability ConfigMap, which are the files that the readiness probe reads.
	availabilityModeKey     = "mode"
	availabilityReplicasKey = "replicas"

	readinessInitialDelaySeconds = 5
	readinessPeriodSeconds       = 3
	readinessTimeoutSeconds      = 5
	// readinessCommandSeconds bounds each redis-cli call of the probe.
	readinessCommandSeconds = 3
)

// ReadinessProbeEnabled reports whether the pods of a cluster have the readiness probe of
// spec.availability.readiness: a cluster with replicas that sets it.
func ReadinessProbeEnabled(spec redisv1.RedkeyConfigSpec) bool {
	return spec.Availability != nil && spec.Availability.Readiness != "" &&
		!spec.IsStandalone() && spec.ReplicasPerPrimary > 0
}

// AvailabilityConfigMapName is the ConfigMap that the readiness probe of a cluster reads its mode from. It is not
// the ConfigMap of redis.conf, so that changing the mode does not recreate any pod.
func AvailabilityConfigMapName(clusterName string) string {
	return clusterName + "-availability"
}

// availabilityData is what the readiness probe of a cluster must read. A cluster that no longer has the probe, or
// that has no replicas, can still run pods that have it: they only check that Redis answers.
func availabilityData(spec redisv1.RedkeyConfigSpec) map[string]string {
	mode := redisv1.ReadinessTCP
	if ReadinessProbeEnabled(spec) {
		mode = spec.Availability.Readiness
	}
	return map[string]string{
		availabilityModeKey:     mode,
		availabilityReplicasKey: strconv.Itoa(int(spec.ReplicasPerPrimary)),
	}
}

// passwordFromConf is the shell code that gives redis-cli the password of a redis.conf, if it has one, without
// putting it on the command line.
func passwordFromConf(conf string) string {
	return fmt.Sprintf(`pass=$(sed -n 's/^requirepass //p' %s 2>/dev/null | tail -n 1)
[ -z "$pass" ] || export REDISCLI_AUTH="$pass"`, conf)
}

// ReadinessScript is the readiness probe of the Redis container with spec.availability.readiness. It reads its mode
// and the replicas per primary from the files of dir. With the mode tcp, it only checks that Redis answers. Otherwise
// (clusterAware, also when the file is missing) a pod is Ready only when the whole cluster is safe: the cluster is
// ok with every slot assigned, every primary with slots has its replicas connected, and the node itself is synced
// (its link with its primary, or its replicas online). A shard that loses its redundancy makes every pod not Ready,
// so that the PodDisruptionBudget does not let another one be evicted until it is back. The flags of CLUSTER NODES
// are compared whole: nofailover contains fail and is not a failure. It only asks the Redis of its pod. Without
// redis-cli in the image it cannot check anything and passes, as the liveness probe does.
func ReadinessScript(port int, dir, conf string) string {
	return fmt.Sprintf(`command -v redis-cli >/dev/null 2>&1 || exit 0
fail() { echo "not ready: $*"; exit 1; }
t=""
command -v timeout >/dev/null 2>&1 && t="timeout %[4]d"
%[3]s
cli() { $t redis-cli -p %[1]d "$@" </dev/null 2>&1 | tr -d '\r'; }

mode=$(cat %[2]s/mode 2>/dev/null)
if [ "$mode" = tcp ]; then
  case "$(cli PING)" in ""|"Could not connect"*|"Error:"*) fail "redis does not answer" ;; esac
  exit 0
fi
min=$(cat %[2]s/replicas 2>/dev/null)
[ -n "$min" ] || min=1

info=$(cli CLUSTER INFO)
for want in cluster_state:ok cluster_slots_assigned:16384 cluster_slots_fail:0; do
  echo "$info" | grep -qx "$want" || fail "not $want: $(echo "$info" | head -n 1)"
done

# CLUSTER NODES: id address flags primary ping pong epoch link-state slot...
set -f
nodes=$(cli CLUSTER NODES)
primaries="" connected="" role="" owns_slots=""
while read -r id _ flags primary _ _ _ link slots; do
  owns=""
  for s in $slots; do case "$s" in \[*) ;; *) owns=1 ;; esac; done
  case ",$flags," in
    *,master,*)
      [ -z "$owns" ] || primaries="$primaries $id"
      case ",$flags," in *,myself,*) role=master owns_slots=$owns ;; esac ;;
    *,slave,*)
      case ",$flags," in *,myself,*) role=slave ;; esac
      case ",$flags," in
        *,fail,* | *",fail?,"* | *,noaddr,* | *,handshake,*) ;;
        *) [ "$link" != connected ] || connected="$connected $primary" ;;
      esac ;;
  esac
done <<EOF
$nodes
EOF
for p in $primaries; do
  n=0
  for r in $connected; do [ "$r" != "$p" ] || n=$((n + 1)); done
  [ "$n" -ge "$min" ] || fail "the primary $p has $n connected replicas, it needs $min"
done

replication=$(cli INFO replication)
if [ "$role" = slave ]; then
  echo "$replication" | grep -qx master_link_status:up || fail "the link with the primary is down"
  echo "$replication" | grep -qx master_sync_in_progress:0 || fail "synchronizing with the primary"
elif [ -n "$owns_slots" ]; then
  online=$(echo "$replication" | grep -c '^slave[0-9]*:.*state=online')
  [ "$online" -ge "$min" ] || fail "$online replicas online, it needs $min"
fi
exit 0
`, port, dir, passwordFromConf(conf), readinessCommandSeconds)
}

// applyReadiness replaces the readiness probe of the Redis container with ReadinessScript and mounts the
// availability ConfigMap that it reads.
func applyReadiness(sts *appsv1.StatefulSet, clusterName string) {
	pod := &sts.Spec.Template.Spec
	optional := true
	pod.Volumes = append(pod.Volumes, corev1.Volume{
		Name: availabilityVolume,
		VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: AvailabilityConfigMapName(clusterName)},
			Optional:             &optional,
		}},
	})
	c := &pod.Containers[0]
	c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: availabilityVolume, MountPath: availabilityDir})
	c.ReadinessProbe = &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{
			Command: []string{"sh", "-c", ReadinessScript(RedisPort, availabilityDir, "/conf/redis.conf")},
		}},
		InitialDelaySeconds: readinessInitialDelaySeconds,
		PeriodSeconds:       readinessPeriodSeconds,
		TimeoutSeconds:      readinessTimeoutSeconds,
		// A degraded shard must stop the evictions at once.
		FailureThreshold: 1,
	}
}

// ReconcileAvailability keeps the availability ConfigMap of a cluster equal to its spec. It is created when the
// cluster has the readiness probe, and afterwards only updated, since pods that still have the probe read it.
func ReconcileAvailability(
	ctx context.Context, c client.Client, config *redisv1.RedkeyConfig, owner *redisv1.Redkey,
) error {
	name := AvailabilityConfigMapName(owner.Name)
	desired := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   owner.Namespace,
			Labels:      mergeMeta(derefMap(config.Spec.Labels), nil, clusterLabels(owner.Name)),
			Annotations: mergeMeta(derefMap(config.Spec.Annotations), nil, nil),
		},
		Data: availabilityData(config.Spec),
	}
	if err := controllerutil.SetOwnerReference(owner, desired, c.Scheme()); err != nil {
		return err
	}

	existing := &corev1.ConfigMap{}
	err := c.Get(ctx, types.NamespacedName{Name: name, Namespace: owner.Namespace}, existing)
	if errors.IsNotFound(err) {
		if !ReadinessProbeEnabled(config.Spec) {
			return nil
		}
		return c.Create(ctx, desired)
	}
	if err != nil {
		return err
	}
	if reflect.DeepEqual(existing.Data, desired.Data) && reflect.DeepEqual(existing.Labels, desired.Labels) &&
		reflect.DeepEqual(existing.Annotations, desired.Annotations) {
		return nil
	}
	existing.Data, existing.Labels, existing.Annotations = desired.Data, desired.Labels, desired.Annotations
	return c.Update(ctx, existing)
}
