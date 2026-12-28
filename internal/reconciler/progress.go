// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
	"github.com/inditextech/redkey-robin/internal/progress"
)

// maxProblemPods is how many pods that are not Ready the message of a stalled configuration names.
const maxProblemPods = 5

// reportProgress publishes whether the configuration of this cycle moves forward (redkey-robin#42): the Progressing
// condition of the RedkeyConfig, which the operator mirrors onto the Redkey, and the gauges of the progress package.
// It only says it: it changes neither the phase, nor the status, nor what Robin does, because an operation that takes
// long is not one that cannot complete, and Robin never abandons one by itself.
//
// The configuration moves forward when its status, its substatus or its partition change, or when a pod of the
// cluster is created, deleted or becomes Ready. When none of that happens for the threshold, the condition is False
// with the reason NoProgress and a message that names the pods that are not Ready and why. It is best-effort, like the
// health conditions: a failure is logged and the next cycle tries again.
func (r *Reconciler) reportProgress(ctx context.Context, config *redisv1.RedkeyConfig) {
	if config.Status.ConfigPhase != redisv1.ConfigPhaseInProgress {
		r.progressTracker.Reset()
		progress.SetIdle()
		r.clearProgressing(ctx, config)
		return
	}

	pods, err := kubernetes.ListPodSnapshots(ctx, r.client, r.clusterName, r.namespace)
	if err != nil {
		r.logger.Warn("Skipping the progress report of the configuration (cannot list the pods)", "error", err)
		return
	}

	existing := meta.FindStatusCondition(config.Status.Conditions, redisv1.ConditionProgressing)
	alreadyStalled := existing != nil && existing.Status == metav1.ConditionFalse
	state := r.progressTracker.Observe(r.now(), config.Name, progressFingerprint(config, pods),
		r.runtimeConfig.NoProgressThresholdFor(config.Spec.RobinConfig), alreadyStalled)
	progress.SetState(state)

	switch {
	case !state.Stalled:
		r.setProgressing(ctx, config, metav1.ConditionTrue, redisv1.ReasonProgressing, "")
	case state.Since.IsZero() && alreadyStalled:
		// Stalled before this Robin started to watch it: its message says since when, and nothing has changed.
	default:
		r.setProgressing(ctx, config, metav1.ConditionFalse, redisv1.ReasonNoProgress,
			noProgressMessage(config, state.Since, pods, r.forcedBlocked, r.cycleWait))
	}
}

// setProgressing writes the condition when it changes, so that a configuration that moves does not cost a write per cycle.
func (r *Reconciler) setProgressing(ctx context.Context, config *redisv1.RedkeyConfig, status metav1.ConditionStatus, reason, message string) {
	if cond := meta.FindStatusCondition(config.Status.Conditions, redisv1.ConditionProgressing); cond != nil &&
		cond.Status == status && cond.Reason == reason && cond.Message == message {
		return
	}
	if status == metav1.ConditionFalse {
		r.logger.Warn("The configuration has made no progress", "name", config.Name, "reason", reason, "message", message)
	}
	meta.SetStatusCondition(&config.Status.Conditions, metav1.Condition{
		Type:               redisv1.ConditionProgressing,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: config.Generation,
	})
	if err := r.client.Status().Update(ctx, config); err != nil {
		r.logger.Warn("Failed to update the Progressing condition (non-critical)", "name", config.Name, "error", err)
	}
}

// clearProgressing removes the condition from a configuration that is not being applied: it is copied from one
// configuration to the next with the rest of the status, and an old NoProgress must not be taken for the new one.
func (r *Reconciler) clearProgressing(ctx context.Context, config *redisv1.RedkeyConfig) {
	if !meta.RemoveStatusCondition(&config.Status.Conditions, redisv1.ConditionProgressing) {
		return
	}
	if err := r.client.Status().Update(ctx, config); err != nil {
		r.logger.Warn("Failed to remove the Progressing condition (non-critical)", "name", config.Name, "error", err)
	}
}

// progressFingerprint is everything that changes while the configuration moves forward, as a string: the status, the
// substatus and the partition, and the pods of the cluster with their UID (a pod that is replaced is a different one),
// whether they are up and whether they are being deleted. A pod that restarts in place keeps its UID and is not
// up for the fingerprint, so a crash loop does not look like progress, and neither does a pod whose readiness comes and
// goes (redkey-robin#213).
func progressFingerprint(config *redisv1.RedkeyConfig, pods []kubernetes.PodSnapshot) string {
	var b strings.Builder
	b.WriteString(config.Status.Status)
	b.WriteByte('|')
	b.WriteString(config.Status.Substatus.Status)
	b.WriteByte('|')
	b.WriteString(strconv.Itoa(config.Status.Substatus.UpgradingPartition))
	for _, pod := range pods {
		b.WriteByte('|')
		b.WriteString(pod.Name)
		b.WriteByte(':')
		b.WriteString(pod.UID)
		switch {
		case pod.Terminating:
			b.WriteString(":T")
		case pod.Up:
			b.WriteString(":U")
		}
	}
	return b.String()
}

// noProgressMessage says what the stalled configuration is doing, what the pods that are not up report and what
// Robin waited for, or was blocked by, in its last cycle (redkey-robin#149), which is what the owner of the cluster
// needs to know to decide (for instance, an image that cannot be pulled, or a pod that does not answer). When a forced
// configuration waits behind it, it says why it cannot replace it. It does not carry the time that has passed, so that
// it does not change, and cost a write, on every cycle.
func noProgressMessage(
	config *redisv1.RedkeyConfig, since time.Time, pods []kubernetes.PodSnapshot, forced forcedBlock, wait waitReason,
) string {
	operation := config.Status.Status
	if operation == "" {
		operation = "The configuration"
	}
	if sub := config.Status.Substatus.Status; sub != "" {
		operation += "/" + sub
	}
	message := fmt.Sprintf("%s has made no progress since %s", operation, since.UTC().Format(time.RFC3339))

	var problems []string
	for _, pod := range pods {
		if !pod.Up && !pod.Terminating && pod.Problem != "" {
			problems = append(problems, fmt.Sprintf("%s (%s)", pod.Name, pod.Problem))
		}
	}
	switch {
	case len(problems) == 0 && wait.empty():
		message += "; every pod is up, so look at the logs of Robin"
	case len(problems) > 0:
		more := ""
		if len(problems) > maxProblemPods {
			more = fmt.Sprintf(" and %d more", len(problems)-maxProblemPods)
			problems = problems[:maxProblemPods]
		}
		message += "; pods that are not Ready: " + strings.Join(problems, ", ") + more
	}
	if !wait.empty() {
		message += "; " + wait.String()
	}
	if forced.config != "" {
		message += fmt.Sprintf("; the forced configuration %s cannot replace it because %s", forced.config, forced.reason)
	}
	return message
}
