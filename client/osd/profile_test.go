package osd

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func TestOSDProfilePlacementAdmission(t *testing.T) {
	o := backoffUnitConnection()
	o.client.options.OSDProfile = control.OSDProfileObjectHash
	request := Request{MapEpoch: 17, Object: Object{Pool: 7, Name: "object", Hash: 0x89abcdef}, Operations: []Operation{{Code: Stat}}}
	if err := o.validatePlacement(request); err != nil {
		t.Fatal(err)
	}
	request.Placement = &Placement{PG: PG{Pool: 7, Seed: 3}, Primary: 3}
	if _, err := o.Request(context.Background(), request); !errors.Is(err, osdproto.ErrRequest) {
		t.Fatal("object-hash profile accepted actual PG", err)
	}
	o.client.options.OSDProfile = control.OSDProfileReplicatedPG
	if err := o.validatePlacement(request); err != nil {
		t.Fatal("actual PG should differ from raw hash", err)
	}
	for _, edit := range []func(*Request){
		func(r *Request) { r.Placement = nil },
		func(r *Request) { r.Placement.Primary++ },
		func(r *Request) { r.Placement.PG.Pool++ },
		func(r *Request) { r.Object.Pool = -1 },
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

func profileName(p control.OSDProfile) string {
	return []string{"v6", "v8", "reply-v8", "v9"}[p]
}
