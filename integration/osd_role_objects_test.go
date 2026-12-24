package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	client "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
)

type stockCopySource struct {
	Name, Data, Header string
	Size               uint64
	MTime              uint32
	Attrs, Entries     map[string]string
}

func stockPublicTarget(t *testing.T, ctx context.Context, admin *control.Client) client.Target {
	entry, _ := osdRoleDump(t, ctx, admin).osd(0)
	for _, a := range entry.Public.Addrvec {
		if a.Type == "v2" {
			return client.Target{ID: 0, Address: fmt.Sprintf("v2:%s/%d", a.Addr, a.Nonce)}
		}
	}
	t.Fatal("missing osd.0 v2 address")
	return client.Target{}
}

func checkStockCopy(t *testing.T, ctx context.Context, admin *control.Client, d *osd.Daemon, id int, pool string, want stockCopySource) {
	target := stockPublicTarget(t, ctx, admin)
	session, err := d.OpenOSD(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(session)
	observer, err := client.Open(ctx, admin, target)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(observer)
	command := func(cmd string) []byte {
		r, err := observer.Command(ctx, ceph.Command{JSON: []byte(cmd)})
		if err != nil || r.Code != 0 {
			t.Fatalf("osd.0 %s: %v %d", cmd, err, r.Code)
		}
		return r.Data
	}
	command(`{"prefix":"config set","var":"osd_op_history_size","val":["1000"]}`)
	defer command(`{"prefix":"config unset","var":"osd_op_history_size"}`)
	p, err := recoveryObjectPlacement(ctx, admin, pool, want.Name)
	if err != nil || p.Acting[0] != 0 {
		t.Fatal(p, err)
	}
	base := client.Request{ClientIncarnation: 7, MapEpoch: p.Epoch, Object: client.Object{Pool: p.PoolID, Name: want.Name, Hash: p.Hash}}
	get := cephosd.CopyGet{MaxBytes: 256}
	req := osd.ObjectRequest{Request: base, CopyGet: &get}
	data, header := "", ""
	attrs, entries := map[string]string{}, map[string]string{}
	pending := map[string]bool{}
	for i := 0; i < 16; i++ {
		r, err := session.Request(ctx, req)
		if err != nil || r.CopyGet == nil || r.UserVersion == 0 {
			t.Fatalf("chunk %d: %v %+v", i, err, r)
		}
		pending[fmt.Sprintf("osd.%d.7:%d ", id, r.Transaction)] = true
		x := r.CopyGet
		if x.Size != want.Size || x.ModificationTime.Seconds != want.MTime || x.Cursor == get.Cursor {
			t.Fatalf("chunk metadata %+v", x)
		}
		if i == 0 {
			req.Operations = []client.Operation{{Code: client.AssertVersion, Version: r.UserVersion}}
		} else if r.UserVersion != req.Operations[0].Version {
			t.Fatal("source version changed")
		}
		data += string(x.Data)
		header += string(x.OmapHeader)
		for k, v := range x.Attributes {
			attrs[k] = string(v)
		}
		if len(x.OmapData) > 0 {
			for k, v := range omapValues(t, x.OmapData, false) {
				entries[k] = string(v)
			}
		}
		get.Cursor = x.Cursor
		if get.Cursor.AttrComplete && get.Cursor.DataComplete && get.Cursor.OmapComplete {
			break
		}
	}
	if len(pending) < 2 || !get.Cursor.OmapComplete || !get.Cursor.DataComplete || !get.Cursor.AttrComplete || data != want.Data || header != want.Header || !maps.Equal(attrs, want.Attrs) || !maps.Equal(entries, want.Entries) {
		t.Fatalf("copy mismatch: %d bytes, %q %v %v cursor %+v", len(data), header, attrs, entries, get.Cursor)
	}
	for deadline := time.Now().Add(20 * time.Second); len(pending) > 0; {
		var history struct {
			Ops []struct{ Description string }
		}
		if err := json.Unmarshal(command(`{"prefix":"dump_historic_ops"}`), &history); err != nil {
			t.Fatal(err)
		}
		for _, op := range history.Ops {
			if strings.Contains(op.Description, want.Name) && strings.Contains(op.Description, "copy-get") {
				for key := range pending {
					if strings.Contains(op.Description, key) {
						delete(pending, key)
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("missing copy requests %v in %+v", pending, history)
		}
		if len(pending) > 0 {
			time.Sleep(250 * time.Millisecond)
		}
	}
	base.Operations = []client.Operation{{Code: client.Delete}}
	if _, err := session.Request(ctx, osd.ObjectRequest{Request: base}); err != nil {
		t.Fatal(err)
	}
	req.Operations = nil
	get.Cursor = cephosd.CopyCursor{}
	missing, err := session.Request(ctx, req)
	var result *client.Error
	if !errors.As(err, &result) || missing.Code != -2 || missing.CopyGet == nil {
		t.Fatalf("missing source: %v %+v", err, missing)
	}
	t.Logf("osd.%d.7 copied %d bytes with xattrs and OMAP from osd.0, verified in op history", id, len(data))
}
