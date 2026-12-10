package osd

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"testing"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func TestOSDProfilePlacementAdmission(t *testing.T) {
	o := backoffUnitConnection()
	o.client.options.OSDProfile = control.OSDProfileObjectHash
	request := OSDRequest{MapEpoch: 17, Object: OSDObject{Pool: 7, Name: "object", Hash: 0x89abcdef}, Operations: []OSDOperation{{Code: OSDStat}}}
	if err := o.validatePlacement(request); err != nil {
		t.Fatal(err)
	}
	request.Placement = &OSDPlacement{PG: OSDPG{Pool: 7, Seed: 3}, Primary: 3}
	if _, err := o.Request(context.Background(), request); !errors.Is(err, osdproto.ErrRequest) {
		t.Fatal("object-hash profile accepted actual PG", err)
	}
	o.client.options.OSDProfile = control.OSDProfileReplicatedPG
	if err := o.validatePlacement(request); err != nil {
		t.Fatal("actual PG should differ from raw hash", err)
	}
	for _, edit := range []func(*OSDRequest){
		func(r *OSDRequest) { r.Placement = nil },
		func(r *OSDRequest) { r.Placement.Primary++ },
		func(r *OSDRequest) { r.Placement.PG.Pool++ },
		func(r *OSDRequest) { r.Object.Pool = -1 },
	} {
		invalid := request
		invalid.Placement = cloneOSDPlacement(request.Placement)
		edit(&invalid)
		if reply, err := o.Request(context.Background(), invalid); !errors.Is(err, osdproto.ErrRequest) || reply.Submission.Transaction != 0 {
			t.Fatal("invalid placement admitted", reply, err)
		}
	}
	if o.client.osdConns().next.Load() != 0 {
		t.Fatal("invalid placement consumed identity")
	}
	copy := cloneOSDPlacement(request.Placement)
	request.Placement.PG.Seed++
	if copy.PG.Seed != 3 {
		t.Fatal("placement alias retained")
	}
}

func TestOSDProfileConnectionAdmission(t *testing.T) {
	if _, err := control.Dial(context.Background(), control.Options{EnableOSD: true, OSDProfile: 255}); !errors.Is(err, control.ErrUnsupportedFeatures) {
		t.Fatal("unknown profile admitted", err)
	}
	if _, err := control.Dial(context.Background(), control.Options{OSDProfile: control.OSDProfileReplicatedPG}); !errors.Is(err, control.ErrOSDDisabled) {
		t.Fatal("replicated profile without OSD enabled", err)
	}
}

// profileRefusal returns the error Dial reports for the OSD profile options,
// or nil when they are admitted. The options name no monitor, so admitted
// options stop at that check before any network activity.
func profileRefusal(options control.Options) error {
	options.Monitors = nil
	_, err := control.Dial(context.Background(), options)
	if err != nil && err.Error() == "ceph: at least one monitor is required" {
		return nil
	}
	return err
}
