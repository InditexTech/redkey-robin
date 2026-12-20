// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"context"
	"testing"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
)

// scaledFixture is a cluster of 3 primaries whose next configuration scales it up to 4 and changes the spec with
// change. The scale is done: finishScaling is what runs when its last phase ends.
func scaledFixture(t *testing.T, change func(*redisv1.RedkeyConfigSpec)) (*inPlaceFixture, *redisv1.RedkeyConfig) {
	t.Helper()
	f := newInPlaceFixture(t, false, nil)
	f.target.Spec.Primaries = 4
	if change != nil {
		change(&f.target.Spec)
	}
	f.target.Status.Status = redisv1.ClusterStatusScalingUp
	return f, f.start()
}

// redkey-robin#194: a scale finished by marking the configuration Applied, so the other changes that came with it (the
// image, the labels, the Redis configuration...) were lost: the Redkey said Ready with the new spec and its pods kept
// running the old template. The cluster goes on to the upgrade for them, with the configuration still in progress.
func TestFinishScaling_GoesOnToTheUpgradeForTheOtherChanges(t *testing.T) {
	cases := map[string]func(*redisv1.RedkeyConfigSpec){
		"image": func(s *redisv1.RedkeyConfigSpec) { s.Image = "redis:8-alpine" },
		"labels": func(s *redisv1.RedkeyConfigSpec) {
			s.Labels = &map[string]string{"team": "infra"}
		},
		"redis configuration": func(s *redisv1.RedkeyConfigSpec) { s.RedisConfig = "maxmemory 100mb" },
		"statefulset override": func(s *redisv1.RedkeyConfigSpec) {
			s.Override = &redisv1.RedkeyOverrideSpec{
				StatefulSet: &redisv1.PartialStatefulSet{Spec: &redisv1.PartialStatefulSetSpec{MinReadySeconds: int32Ptr(10)}},
			}
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			f, target := scaledFixture(t, change)

			schedule, err := f.cr.finishScaling(context.Background(), target, f.previous, nil, "scale up")
			if err != nil {
				t.Fatal(err)
			}

			if schedule != reconcileImmediately {
				t.Errorf("schedule = %v, want the upgrade to start at once", schedule)
			}
			got := f.config()
			if got.Status.Status != redisv1.ClusterStatusUpgrading {
				t.Errorf("status = %s, want Upgrading", got.Status.Status)
			}
			if got.Status.ConfigPhase != redisv1.ConfigPhaseInProgress {
				t.Errorf("configuration phase = %s, want InProgress: the upgrade has not been done", got.Status.ConfigPhase)
			}
		})
	}
}

func TestFinishScaling_WithNothingElseToApplyMarksTheConfigurationApplied(t *testing.T) {
	cases := map[string]func(*redisv1.RedkeyConfigSpec){
		"topology only": nil,
		"Service and PDB": func(s *redisv1.RedkeyConfigSpec) {
			s.Override = serviceOverride(map[string]string{"platform.inditex.dev/team": "infra"})
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			f, target := scaledFixture(t, change)

			if _, err := f.cr.finishScaling(context.Background(), target, f.previous, nil, "scale up"); err != nil {
				t.Fatal(err)
			}

			got := f.config()
			if got.Status.Status != redisv1.ClusterStatusReady || got.Status.ConfigPhase != redisv1.ConfigPhaseApplied {
				t.Errorf("the configuration is %s/%s, want Applied/Ready", got.Status.ConfigPhase, got.Status.Status)
			}
		})
	}
}

// Fast scaling and a configuration with no previous one have nothing to compare with: the scale is the whole
// operation, as it was.
func TestFinishScaling_WithoutAPreviousConfigurationMarksItApplied(t *testing.T) {
	f, target := scaledFixture(t, func(s *redisv1.RedkeyConfigSpec) { s.Image = "redis:8-alpine" })

	if _, err := f.cr.finishScaling(context.Background(), target, nil, nil, "fast scaling"); err != nil {
		t.Fatal(err)
	}

	got := f.config()
	if got.Status.Status != redisv1.ClusterStatusReady || got.Status.ConfigPhase != redisv1.ConfigPhaseApplied {
		t.Errorf("the configuration is %s/%s, want Applied/Ready", got.Status.ConfigPhase, got.Status.Status)
	}
}
