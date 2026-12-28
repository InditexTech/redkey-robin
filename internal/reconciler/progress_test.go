// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/kubernetes"
	"github.com/inditextech/redkey-robin/internal/progress"
)

var progressT0 = time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

// progressPod is a pod of the cluster that is up or not. It is never Ready: the progress does not look at it.
func progressPod(name string, up bool, waiting string) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default", UID: types.UID("uid-" + name),
			Labels: map[string]string{ClusterLabel: "test-cluster", "redkey.inditex.dev/component": "redis"},
		},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			PodIP:             "10.0.0.1",
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "redis", Started: &up}},
		},
	}
	if waiting != "" {
		pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: waiting}}
	}
	return pod
}

// upgradeInProgress is a Rolling N+1 upgrade whose extra pods cannot start: the case of redkey-robin#42.
func upgradeInProgress() *redisv1.RedkeyConfig {
	config := makeConfigWithLabels("test-cluster-2", 2, redisv1.ConfigPhaseInProgress, 3, 0)
	config.Status.Status = redisv1.ClusterStatusUpgrading
	config.Status.Substatus.Status = redisv1.SubstatusUpgradeScalingUp
	return config
}

func progressReconciler(t *testing.T, threshold time.Duration, objs ...client.Object) (*Reconciler, *time.Time) {
	t.Helper()
	r := newTestReconciler(objs...)
	r.runtimeConfig.SetNoProgressThreshold(threshold)
	now := progressT0
	r.now = func() time.Time { return now }
	return r, &now
}

func storedConfig(t *testing.T, r *Reconciler, name string) *redisv1.RedkeyConfig {
	t.Helper()
	config := &redisv1.RedkeyConfig{}
	if err := r.client.Get(context.Background(), types.NamespacedName{Name: name, Namespace: "default"}, config); err != nil {
		t.Fatal(err)
	}
	return config
}

func progressingOf(config *redisv1.RedkeyConfig) *metav1.Condition {
	return meta.FindStatusCondition(config.Status.Conditions, redisv1.ConditionProgressing)
}

func report(t *testing.T, r *Reconciler, name string) *redisv1.RedkeyConfig {
	t.Helper()
	config := storedConfig(t, r, name)
	r.reportProgress(context.Background(), config)
	return storedConfig(t, r, name)
}

func TestReportProgress_ABadImageIsReportedOnceTheThresholdPasses(t *testing.T) {
	threshold := 30 * time.Minute
	r, now := progressReconciler(t, threshold, upgradeInProgress(),
		progressPod("test-cluster-0", true, ""), progressPod("test-cluster-1", true, ""),
		progressPod("test-cluster-3", false, "ImagePullBackOff"), progressPod("test-cluster-4", false, "ErrImagePull"))

	first := progressingOf(report(t, r, "test-cluster-2"))
	if first == nil || first.Status != metav1.ConditionTrue || first.Reason != redisv1.ReasonProgressing {
		t.Fatalf("first cycle: %+v, want Progressing=True/Progressing", first)
	}
	*now = progressT0.Add(threshold - time.Minute)
	if got := progressingOf(report(t, r, "test-cluster-2")); got.Status != metav1.ConditionTrue {
		t.Fatalf("before the threshold: %+v, want it to still be True", got)
	}

	*now = progressT0.Add(threshold)
	stalled := progressingOf(report(t, r, "test-cluster-2"))

	if stalled.Status != metav1.ConditionFalse || stalled.Reason != redisv1.ReasonNoProgress {
		t.Fatalf("at the threshold: %+v, want Progressing=False/NoProgress", stalled)
	}
	for _, want := range []string{
		"Upgrading/" + redisv1.SubstatusUpgradeScalingUp + " has made no progress since 2026-12-17T10:00:00Z",
		"test-cluster-3 (ImagePullBackOff)", "test-cluster-4 (ImagePullBackOff)",
	} {
		if !strings.Contains(stalled.Message, want) {
			t.Errorf("the message %q does not say %q", stalled.Message, want)
		}
	}
	if strings.Contains(stalled.Message, "test-cluster-0") {
		t.Errorf("the message %q names a pod that is Ready", stalled.Message)
	}
	if p, n := progress.Gauges(); p != 0 || n != threshold.Seconds() {
		t.Errorf("gauges: progressing %v, seconds %v, want 0 and %v", p, n, threshold.Seconds())
	}
	stored := storedConfig(t, r, "test-cluster-2")
	if stored.Status.ConfigPhase != redisv1.ConfigPhaseInProgress || stored.Status.Status != redisv1.ClusterStatusUpgrading {
		t.Errorf("reporting changed the phase or the status: %+v", stored.Status)
	}
}

func TestReportProgress_AStalledConfigIsNotWrittenAgainWhileNothingChanges(t *testing.T) {
	r, now := progressReconciler(t, time.Minute, upgradeInProgress(), progressPod("test-cluster-3", false, "ImagePullBackOff"))
	report(t, r, "test-cluster-2")
	*now = progressT0.Add(time.Minute)
	stalled := report(t, r, "test-cluster-2")

	for i := 1; i <= 3; i++ {
		*now = progressT0.Add(time.Minute + time.Duration(i)*time.Minute)
		again := report(t, r, "test-cluster-2")
		if again.ResourceVersion != stalled.ResourceVersion {
			t.Fatalf("cycle %d wrote the config again (%s -> %s) though nothing changed", i, stalled.ResourceVersion, again.ResourceVersion)
		}
	}
}

func TestReportProgress_ProgressStartsTheCountAgain(t *testing.T) {
	r, now := progressReconciler(t, time.Minute, upgradeInProgress(), progressPod("test-cluster-3", false, "ImagePullBackOff"))
	report(t, r, "test-cluster-2")
	*now = progressT0.Add(time.Minute)
	if got := progressingOf(report(t, r, "test-cluster-2")); got.Status != metav1.ConditionFalse {
		t.Fatalf("it did not stall: %+v", got)
	}

	// The corrected image is pulled and the pod starts: Robin did not do anything, the cluster moved.
	pod := &corev1.Pod{}
	if err := r.client.Get(context.Background(), types.NamespacedName{Name: "test-cluster-3", Namespace: "default"}, pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.ContainerStatuses[0].Started = new(true)
	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{}
	if err := r.client.Status().Update(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	*now = progressT0.Add(2 * time.Minute)

	got := progressingOf(report(t, r, "test-cluster-2"))

	if got.Status != metav1.ConditionTrue || got.Reason != redisv1.ReasonProgressing || got.Message != "" {
		t.Errorf("after a pod became Ready: %+v, want Progressing=True without a message", got)
	}
}

func TestReportProgress_ASubstatusChangeIsProgress(t *testing.T) {
	r, now := progressReconciler(t, time.Minute, upgradeInProgress())
	report(t, r, "test-cluster-2")

	config := storedConfig(t, r, "test-cluster-2")
	config.Status.Substatus.Status = "SyncingReplicas"
	if err := r.client.Status().Update(context.Background(), config); err != nil {
		t.Fatal(err)
	}
	*now = progressT0.Add(time.Minute)

	if got := progressingOf(report(t, r, "test-cluster-2")); got.Status != metav1.ConditionTrue {
		t.Errorf("a step of the upgrade is progress: %+v, want True", got)
	}
}

func TestReportProgress_AStallSurvivesARestartOfRobin(t *testing.T) {
	config := upgradeInProgress()
	meta.SetStatusCondition(&config.Status.Conditions, metav1.Condition{
		Type: redisv1.ConditionProgressing, Status: metav1.ConditionFalse, Reason: redisv1.ReasonNoProgress,
		Message: "Upgrading/UpgradeScalingUp has made no progress since 2026-12-17T08:00:00Z; pods that are not Ready: test-cluster-3 (ImagePullBackOff)",
	})
	r, now := progressReconciler(t, 30*time.Minute, config, progressPod("test-cluster-3", false, "ImagePullBackOff"))

	got := progressingOf(report(t, r, "test-cluster-2"))
	if got.Status != metav1.ConditionFalse || !strings.Contains(got.Message, "since 2026-12-17T08:00:00Z") {
		t.Fatalf("the new Robin replaced the report: %+v", got)
	}
	*now = progressT0.Add(time.Hour)
	if got := progressingOf(report(t, r, "test-cluster-2")); got.Status != metav1.ConditionFalse {
		t.Errorf("an hour later: %+v, want the report to stay until something changes", got)
	}
}

func TestReportProgress_NeverReportsWithAZeroThreshold(t *testing.T) {
	r, now := progressReconciler(t, 0, upgradeInProgress(), progressPod("test-cluster-3", false, "ImagePullBackOff"))
	report(t, r, "test-cluster-2")
	*now = progressT0.Add(24 * time.Hour)

	if got := progressingOf(report(t, r, "test-cluster-2")); got.Status != metav1.ConditionTrue {
		t.Errorf("with the report off: %+v, want True", got)
	}
}

// The threshold is the one the configuration in progress carries (the update that triggers the upgrade can set it), and
// the flag only when it does not.
func TestReportProgress_TheThresholdOfTheConfigurationInProgressWins(t *testing.T) {
	withThreshold := func(seconds int) *redisv1.RedkeyConfig {
		config := upgradeInProgress()
		config.Spec.RobinConfig = &redisv1.RobinConfig{
			Reconciler: &redisv1.RobinConfigReconciler{NoProgressThresholdSeconds: &seconds},
		}
		return config
	}

	t.Run("shorter than the flag", func(t *testing.T) {
		r, now := progressReconciler(t, time.Hour, withThreshold(60), progressPod("test-cluster-3", false, "ImagePullBackOff"))
		report(t, r, "test-cluster-2")
		*now = progressT0.Add(59 * time.Second)
		if got := progressingOf(report(t, r, "test-cluster-2")); got.Status != metav1.ConditionTrue {
			t.Fatalf("before its threshold: %+v, want True", got)
		}
		*now = progressT0.Add(time.Minute)
		if got := progressingOf(report(t, r, "test-cluster-2")); got.Status != metav1.ConditionFalse || got.Reason != redisv1.ReasonNoProgress {
			t.Errorf("at its threshold, far below the flag: %+v, want Progressing=False/NoProgress", got)
		}
	})

	t.Run("zero turns the report off though the flag is set", func(t *testing.T) {
		r, now := progressReconciler(t, time.Minute, withThreshold(0), progressPod("test-cluster-3", false, "ImagePullBackOff"))
		report(t, r, "test-cluster-2")
		*now = progressT0.Add(24 * time.Hour)
		if got := progressingOf(report(t, r, "test-cluster-2")); got.Status != metav1.ConditionTrue {
			t.Errorf("with the report off in the configuration: %+v, want True", got)
		}
	})
}

func TestReportProgress_AConfigThatIsNotBeingAppliedHasNoCondition(t *testing.T) {
	applied := makeConfigWithLabels("test-cluster-1", 1, redisv1.ConfigPhaseApplied, 3, 0)
	// It was copied, with the rest of the status, from a configuration that stalled.
	meta.SetStatusCondition(&applied.Status.Conditions, metav1.Condition{
		Type: redisv1.ConditionProgressing, Status: metav1.ConditionFalse, Reason: redisv1.ReasonNoProgress, Message: "old",
	})
	r, _ := progressReconciler(t, time.Minute, applied)
	progress.SetState(progress.State{Stalled: true, Idle: time.Hour})

	got := report(t, r, "test-cluster-1")

	if c := progressingOf(got); c != nil {
		t.Errorf("an applied configuration keeps %+v, want no Progressing condition", c)
	}
	if p, n := progress.Gauges(); p != 1 || n != 0 {
		t.Errorf("gauges: progressing %v, seconds %v, want the values of an idle Robin (1, 0)", p, n)
	}
}

func TestNoProgressMessageNamesAtMostFivePods(t *testing.T) {
	config := upgradeInProgress()
	names := []string{"c-1", "c-2", "c-3", "c-4", "c-5", "c-6", "c-7"}
	pods := make([]kubernetes.PodSnapshot, 0, len(names))
	for _, name := range names {
		pods = append(pods, kubernetes.PodSnapshot{Name: name, Problem: "Pending"})
	}

	message := noProgressMessage(config, progressT0, pods, forcedBlock{}, waitReason{})

	if !strings.Contains(message, "c-5 (Pending) and 2 more") || strings.Contains(message, "c-6") {
		t.Errorf("message %q, want five pods and \"and 2 more\"", message)
	}
}

func TestNoProgressMessageWhenEveryPodIsUp(t *testing.T) {
	config := makeConfigWithLabels("test-cluster-2", 2, redisv1.ConfigPhaseInProgress, 3, 0)
	config.Status.Status = redisv1.ClusterStatusScalingDown

	message := noProgressMessage(config, progressT0, []kubernetes.PodSnapshot{{Name: "c-0", Up: true}}, forcedBlock{},
		waitReason{})

	want := "ScalingDown has made no progress since 2026-12-17T10:00:00Z; every pod is up, so look at the logs of Robin"
	if message != want {
		t.Errorf("message %q, want %q", message, want)
	}
}

// A readiness probe that depends on the state of the cluster makes the pods come and go: that is not progress, and it
// must not hide that the configuration has stalled (redkey-robin#213).
func TestReportProgress_AReadinessThatComesAndGoesIsNotProgress(t *testing.T) {
	r, now := progressReconciler(t, time.Minute, upgradeInProgress(), progressPod("test-cluster-0", true, ""))
	report(t, r, "test-cluster-2")

	pod := &corev1.Pod{}
	if err := r.client.Get(context.Background(), types.NamespacedName{Name: "test-cluster-0", Namespace: "default"}, pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.Conditions[0].Status = corev1.ConditionTrue
	if err := r.client.Status().Update(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	*now = progressT0.Add(time.Minute)

	if got := progressingOf(report(t, r, "test-cluster-2")); got.Status != metav1.ConditionFalse || got.Reason != redisv1.ReasonNoProgress {
		t.Errorf("got %+v, want NoProgress", got)
	}
}

func TestNoProgressMessageSaysWhatRobinWaitsForOrIsBlockedBy(t *testing.T) {
	config := upgradeInProgress()
	config.Status.Substatus.Status = "FailingOver"
	ready := []kubernetes.PodSnapshot{{Name: "test-cluster-1", Up: true}}
	for _, tt := range []struct {
		name string
		pods []kubernetes.PodSnapshot
		wait waitReason
		want string
	}{
		{"an upgrade that waits on a pod that does not answer", ready,
			waitReason{kind: waitKindWaiting, text: "pod 1 is not reachable"},
			"Upgrading/FailingOver has made no progress since 2026-12-17T10:00:00Z; Robin is waiting: pod 1 is not reachable"},
		{"a blocked upgrade", ready,
			waitReason{kind: waitKindBlocked, text: "pods 2 and 5 both claim slots 0-5460"},
			"Upgrading/FailingOver has made no progress since 2026-12-17T10:00:00Z; Robin is blocked: pods 2 and 5 both " +
				"claim slots 0-5460"},
		{"a wait, and a pod that is not Ready", []kubernetes.PodSnapshot{{Name: "test-cluster-6", Problem: "Pending"}},
			waitReason{kind: waitKindWaiting, text: "waiting for pods [6] to be Ready"},
			"Upgrading/FailingOver has made no progress since 2026-12-17T10:00:00Z; pods that are not Ready: " +
				"test-cluster-6 (Pending); Robin is waiting: waiting for pods [6] to be Ready"},
		{"a cycle that failed", ready,
			cycleWaitReason(errors.New("node 10.244.0.9:6379 owns slot 42\nmore output")),
			"Upgrading/FailingOver has made no progress since 2026-12-17T10:00:00Z; the last cycle of Robin failed: " +
				"node 10.244.0.9:6379 owns slot 42"},
	} {
		if got := noProgressMessage(config, progressT0, tt.pods, forcedBlock{}, tt.wait); got != tt.want {
			t.Errorf("%s:\n got %q\nwant %q", tt.name, got, tt.want)
		}
	}
}

func TestReportProgress_TheMessageDoesNotChangeWhileTheReasonDoesNot(t *testing.T) {
	r, now := progressReconciler(t, time.Minute, upgradeInProgress(), progressPod("test-cluster-0", true, ""))
	r.cycleWait = waitReason{kind: waitKindWaiting, text: "pod 1 is not reachable"}
	report(t, r, "test-cluster-2")
	*now = progressT0.Add(time.Minute)
	stalled := report(t, r, "test-cluster-2")
	if c := progressingOf(stalled); c == nil || !strings.HasSuffix(c.Message, "; Robin is waiting: pod 1 is not reachable") {
		t.Fatalf("condition %+v, want the reason in its message", c)
	}

	for i := 1; i <= 3; i++ {
		*now = progressT0.Add(time.Minute + time.Duration(i)*time.Minute)
		if again := report(t, r, "test-cluster-2"); again.ResourceVersion != stalled.ResourceVersion {
			t.Fatalf("cycle %d wrote the config again though the reason did not change", i)
		}
	}

	r.cycleWait = waitReason{kind: waitKindBlocked, text: "pods 2 and 5 both claim slots 0-5460"}
	if c := progressingOf(report(t, r, "test-cluster-2")); !strings.HasSuffix(c.Message, "; Robin is blocked: pods 2 and 5 "+
		"both claim slots 0-5460") {
		t.Fatalf("message %q, want the new reason", c.Message)
	}
}

func TestDescribeWaitAndTheReasonOfAFailedCycle(t *testing.T) {
	if got := describeWait("Not all nodes available for scale up, will retry", "available", 4, "expected", 5); got !=
		"Not all nodes available for scale up (available 4, expected 5)" {
		t.Errorf("describeWait = %q", got)
	}
	if got := describeWait("Failed to attach replicas during scale up, will retry", "error",
		errors.New("CLUSTER REPLICATE on 10.0.0.1:6379: ERR\nline 2")); got !=
		"Failed to attach replicas during scale up (error CLUSTER REPLICATE on 10.0.0.1:6379: ERR)" {
		t.Errorf("describeWait with an error = %q", got)
	}
	if got := cycleWaitReason(fmt.Errorf("initializing nodes: %w", podNotServingError{name: "c-1"})); got.kind != waitKindWaiting {
		t.Errorf("a pod that is not there yet is %q, want a wait", got.kind)
	}
}
