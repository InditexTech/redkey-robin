// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package kubernetes

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
)

func TestBuildStatefulSet_RedisLivenessProbePingsRedis(t *testing.T) {
	persistent := testConfig()
	persistent.Spec.Ephemeral = false
	persistent.Spec.Storage = "1Gi"
	for name, cfg := range map[string]*redisv1.RedkeyConfig{
		"ephemeral": testConfig(), "persistent": persistent, "standalone": standaloneConfig(),
	} {
		c := buildStatefulSet("test-cluster", "default", cfg, testOwner()).Spec.Template.Spec.Containers[0]
		probe := c.LivenessProbe
		if probe == nil || probe.Exec == nil || probe.TCPSocket != nil {
			t.Fatalf("%s: the liveness probe must be an exec probe, got %+v", name, probe)
		}
		if got := strings.Join(probe.Exec.Command, " "); !strings.Contains(got, "redis-cli -h 127.0.0.1 -p 6379 PING") {
			t.Errorf("%s: the probe must PING Redis, got %q", name, got)
		}
		if probe.PeriodSeconds != 10 || probe.TimeoutSeconds != 5 || probe.FailureThreshold != 6 {
			t.Errorf("%s: thresholds period=%d timeout=%d failure=%d, want 10/5/6",
				name, probe.PeriodSeconds, probe.TimeoutSeconds, probe.FailureThreshold)
		}
		if c.ReadinessProbe == nil || c.ReadinessProbe.TCPSocket == nil {
			t.Errorf("%s: the readiness probe must stay a tcpSocket probe, got %+v", name, c.ReadinessProbe)
		}
	}
}

// TestLivenessScript runs the probe with a redis-cli that prints and exits like the real one in each case.
func TestLivenessScript(t *testing.T) {
	_, noTimeout := exec.LookPath("timeout")
	cases := []struct {
		name  string
		cli   string // body of the fake redis-cli
		alive bool
		hang  bool
	}{
		{name: "PONG", cli: `echo PONG`, alive: true},
		{name: "a password is needed", cli: `echo "NOAUTH Authentication required."`, alive: true},
		{name: "loading", cli: `echo "LOADING Redis is loading the dataset in memory"`, alive: true},
		{name: "busy script", cli: `echo "BUSY Redis is busy running a script."`, alive: true},
		// An error reply with a non-zero exit (redis-cli -e, or a client that behaves like it) is still a reply.
		{name: "error reply with a non-zero exit", cli: `echo "MASTERDOWN Link with MASTER is down"; exit 1`, alive: true},
		{name: "refused", cli: `echo "Could not connect to Redis at 127.0.0.1:6379: Connection refused" >&2; exit 1`},
		{name: "closed", cli: `echo "Error: Server closed the connection"; exit 1`},
		{name: "no reply", cli: `exit 1`},
		{name: "hung", cli: `exec sleep 30`, hang: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.hang && noTimeout != nil {
				t.Skip("no timeout command: the kubelet bounds the probe")
			}
			dir := t.TempDir()
			cli := filepath.Join(dir, "redis-cli")
			if err := os.WriteFile(cli, []byte("#!/bin/sh\n"+tc.cli+"\n"), 0o755); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command("sh", "-c", LivenessScript(RedisPort, 1))
			cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"))
			out, err := cmd.CombinedOutput()
			if alive := err == nil; alive != tc.alive {
				t.Fatalf("alive=%v, want %v (output %q)", alive, tc.alive, out)
			}
			if !tc.alive && !strings.Contains(string(out), "redis does not answer PING within 1s") {
				t.Errorf("the probe must say why it failed, got %q", out)
			}
		})
	}
}

func TestLivenessScriptPassesWithoutRedisCli(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("no sh")
	}
	cmd := exec.Command(sh, "-c", LivenessScript(RedisPort, 1))
	cmd.Env = []string{"PATH=" + t.TempDir()}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("without redis-cli the probe cannot check Redis and must pass: %v %q", err, out)
	}
}
