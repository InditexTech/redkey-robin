// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/inditextech/redkey-robin/internal/kubernetes"
	"github.com/inditextech/redkey-robin/internal/redis"
)

// The Redis container of an ephemeral cluster starts through a script that refuses to start Redis a
// second time: the container is restarted in place with the same IP and none of its data, and a node
// that came back under a new ID at the address its replica is connected to would make the replica
// discard its copy of the shard.
var _ = Describe("Restart guard of the Redis container of an ephemeral cluster", func() {
	It("starts Redis the first time and does not start it again", func() {
		requireRedisBinaries()
		ctx := context.Background()
		port := freeRedisPort()
		dir, guard := GinkgoT().TempDir(), GinkgoT().TempDir()
		conf := filepath.Join(dir, "redis.conf")
		Expect(os.WriteFile(conf, []byte(fmt.Sprintf(
			"port %d\nbind 127.0.0.1\ndir %s\ncluster-enabled yes\ncluster-config-file %s\nappendonly no\nsave \"\"\n",
			port, dir, filepath.Join(dir, "nodes.conf"))), 0o600)).To(Succeed())
		script := kubernetes.RestartGuardScript(guard, conf)

		first := exec.Command("sh", "-c", script)
		Expect(first.Start()).To(Succeed())
		DeferCleanup(func() {
			if first.ProcessState == nil {
				_ = first.Process.Kill()
				_ = first.Wait()
			}
		})
		c := redis.NewClient(fmt.Sprintf("127.0.0.1:%d", port), "")
		DeferCleanup(c.Close)
		Expect(c.CheckConnection(ctx, int(redisStartupTimeout/redisPollInterval), redisPollInterval)).To(Succeed(),
			"the first start must run Redis")
		Expect(filepath.Join(guard, "started")).To(BeAnExistingFile())

		// The container is killed (an OOM kill, a crash) and the kubelet runs the same command again.
		Expect(first.Process.Kill()).To(Succeed())
		_ = first.Wait()
		Expect(os.Remove(filepath.Join(dir, "nodes.conf"))).To(Or(Succeed(), MatchError(os.ErrNotExist)))

		second := exec.Command("sh", "-c", script)
		err := second.Run()
		var exit *exec.ExitError
		Expect(errors.As(err, &exit)).To(BeTrue(), "the second start must fail, got %v", err)
		Expect(exit.ExitCode()).To(Equal(78))

		probe := redis.NewClient(fmt.Sprintf("127.0.0.1:%d", port), "")
		DeferCleanup(probe.Close)
		Consistently(func() error {
			cctx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			_, err := probe.ClusterMyID(cctx)
			return err
		}, 2*time.Second, 200*time.Millisecond).ShouldNot(Succeed(), "Redis must not be listening after the second start")
	})
})
