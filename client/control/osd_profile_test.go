package control

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

func TestOSDProfileConnectionAdmission(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options Options
		want    error
	}{
		{"unknown", Options{EnableOSD: true, OSDProfile: 255}, ceph.ErrFeatures},
		{"cache without OSD", Options{EnableOSDCachePools: true}, ErrOSDDisabled},
		{"default CRUSH without OSD", Options{EnableOSDDefaultCrush: true}, ErrOSDDisabled},
		{"replicated without OSD", Options{OSDProfile: OSDProfileReplicatedPG}, ErrOSDDisabled},
		{"reply v8 without OSD", Options{OSDProfile: OSDProfileReplicatedPGReplyV8}, ErrOSDDisabled},
		{"request v9 without OSD", Options{OSDProfile: OSDProfileReplicatedPGRequestV9ReplyV8}, ErrOSDDisabled},
		{"default CRUSH object hash", Options{EnableOSD: true, EnableOSDDefaultCrush: true}, ceph.ErrFeatures},
		{"default CRUSH reply v6", Options{EnableOSD: true, EnableOSDDefaultCrush: true, OSDProfile: OSDProfileReplicatedPG}, ceph.ErrFeatures},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateOSDProfile(tc.options); !errors.Is(err, tc.want) {
				t.Fatalf("validate profile: %v, want %v", err, tc.want)
			}
			if c, err := Dial(context.Background(), tc.options); c != nil || !errors.Is(err, tc.want) {
				t.Fatalf("Dial: %v, want %v before monitor selection", err, tc.want)
			}
		})
	}
}

func TestOSDProfileOptions(t *testing.T) {
	for _, profile := range []OSDProfile{OSDProfileObjectHash, OSDProfileReplicatedPG, OSDProfileReplicatedPGReplyV8, OSDProfileReplicatedPGRequestV9ReplyV8} {
		for _, cache := range []bool{false, true} {
			options := Options{EnableOSD: true, OSDProfile: profile, EnableOSDCachePools: cache}
			if err := validateOSDProfile(options); err != nil {
				t.Errorf("profile %d cache %t: %v", profile, cache, err)
			}
		}
	}
	for _, profile := range []OSDProfile{OSDProfileReplicatedPGReplyV8, OSDProfileReplicatedPGRequestV9ReplyV8} {
		if err := validateOSDProfile(Options{EnableOSD: true, OSDProfile: profile, EnableOSDDefaultCrush: true}); err != nil {
			t.Errorf("default CRUSH profile %d: %v", profile, err)
		}
	}
}
