// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	goredis "github.com/redis/go-redis/v9"

	"github.com/inditextech/redkey-robin/internal/kubernetes"
)

var _ = Describe("The cluster-aware readiness probe (real Redis)", Label("redis"), func() {
	// probe runs the script of the node as the kubelet would, with the files of the availability ConfigMap (mode and
	// replicas, when they are not empty) and the redis.conf that it reads the password from.
	probe := func(ctx context.Context, s *redisServer, mode, replicas, conf string) (string, error) {
		GinkgoHelper()
		dir := GinkgoT().TempDir()
		for name, content := range map[string]string{"mode": mode, "replicas": replicas, "redis.conf": conf} {
			if content != "" {
				Expect(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600)).To(Succeed())
			}
		}
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		script := kubernetes.ReadinessScript(s.port, dir, filepath.Join(dir, "redis.conf"))
		out, err := exec.CommandContext(ctx, "sh", "-c", script).CombinedOutput()
		return string(out), err
	}
	ready := func(ctx context.Context, s *redisServer) (string, error) {
		GinkgoHelper()
		return probe(ctx, s, "clusterAware", "1", "")
	}

	// cluster starts three primaries with a replica each, the replica of the second one with nofailover.
	cluster := func(ctx context.Context) (primaries, replicas []*redisServer) {
		GinkgoHelper()
		requireRedisBinaries()
		for _, name := range []string{"a", "b", "c"} {
			primaries = append(primaries, startUpgradeServer(name, true))
		}
		for _, name := range []string{"a1", "b1", "c1"} {
			extra := []string{}
			if name == "b1" {
				extra = append(extra, "cluster-replica-no-failover yes")
			}
			replicas = append(replicas, startUpgradeServer(name, true, extra...))
		}
		formRedisCluster(ctx, primaries...)
		for _, r := range replicas {
			meetRedis(ctx, primaries[0], r)
		}
		waitRedisConverged(ctx, append(append([]*redisServer{}, primaries...), replicas...)...)
		for i, r := range replicas {
			Expect(r.client().ClusterReplicate(ctx, primaries[i].id(ctx))).To(Succeed())
		}
		for _, s := range append(append([]*redisServer{}, primaries...), replicas...) {
			eventuallyRedis(func(g Gomega) {
				out, err := ready(ctx, s)
				g.Expect(err).NotTo(HaveOccurred(), "%s: %s", s.name, out)
			})
		}
		return primaries, replicas
	}

	It("is ready on every node of a healthy cluster, and on none while a shard has no replica", func(ctx SpecContext) {
		primaries, replicas := cluster(ctx)
		nodes := append(append([]*redisServer{}, primaries...), replicas[0], replicas[2])
		_, err := probe(ctx, primaries[0], "clusterAware", "2", "")
		Expect(err).To(HaveOccurred(), "2 replicas are needed")
		pristine := startUpgradeServer("pristine", true)
		_, err = ready(ctx, pristine)
		Expect(err).To(HaveOccurred(), "a node that has not joined is not ready")

		replicas[1].stop()

		for _, s := range nodes {
			eventuallyRedis(func(g Gomega) {
				out, err := ready(ctx, s)
				g.Expect(err).To(HaveOccurred(), "%s is ready", s.name)
				g.Expect(out).To(ContainSubstring("replica"), s.name)
			})
			_, err := probe(ctx, s, "tcp", "1", "")
			Expect(err).NotTo(HaveOccurred(), "%s: the mode tcp only checks that Redis answers", s.name)
			_, err = probe(ctx, s, "", "", "")
			Expect(err).To(HaveOccurred(), "%s: without files the mode is clusterAware", s.name)
		}
		primaries[2].stop()
		_, err = probe(ctx, primaries[2], "tcp", "1", "")
		Expect(err).To(HaveOccurred(), "a Redis that is down is not ready in any mode")
	})

	It("is not ready on a replica whose primary is gone", func(ctx SpecContext) {
		primaries, replicas := cluster(ctx)

		primaries[1].stop()

		out, err := ready(ctx, replicas[1])
		Expect(err).To(HaveOccurred(), out)
	})

	It("reads the password from redis.conf", func(ctx SpecContext) {
		primaries, replicas := cluster(ctx)
		for _, s := range append(append([]*redisServer{}, replicas...), primaries...) {
			client := goredis.NewClient(&goredis.Options{Addr: s.addr()})
			DeferCleanup(client.Close)
			Expect(client.ConfigSet(ctx, "masterauth", "secret").Err()).To(Succeed())
			Expect(client.ConfigSet(ctx, "requirepass", "secret").Err()).To(Succeed())
		}

		out, err := probe(ctx, primaries[0], "clusterAware", "1", "requirepass secret\n")
		Expect(err).NotTo(HaveOccurred(), out)
		_, err = probe(ctx, primaries[0], "clusterAware", "1", "requirepass old\n")
		Expect(err).To(HaveOccurred())
		_, err = probe(ctx, primaries[0], "tcp", "1", "requirepass old\n")
		Expect(err).NotTo(HaveOccurred(), "a NOAUTH reply is an answer")
	})
})
