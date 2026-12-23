package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Hold inbound bytes on just the mutation connection. The independent
// reader is the barrier proving execution before the PG moves.
type mdsHeldRead struct {
	net.Conn
	armed   atomic.Bool
	release chan struct{}
}

func (c *mdsHeldRead) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if c.armed.Load() {
		<-c.release
	}
	return n, err
}

func (r *mdsNativeRun) dataObject(label, pool, ns, name string) nativeMDSRoleObject {
	receipt := mdsRole(r.t, r.ctx, r.dir, label, "data-object", pool+":"+ns+":"+name)
	var got nativeMDSRoleObject
	if receipt.Error != "" || json.Unmarshal(receipt.Objects, &got) != nil {
		r.t.Fatal("native data object", label, receipt.Error)
	}
	return got
}

func (r *mdsNativeRun) ecDataPool(pool string) func() {
	t, ctx, admin := r.t, r.ctx, r.admin
	var undo []map[string]any
	cleanup := func() {
		for i := len(undo) - 1; i >= 0; i-- {
			cmd := undo[i]
			func() {
				if cmd["prefix"] == "osd pool rm" {
					defer osdRoleConfig(t, ctx, admin, "mon", "mon_allow_pool_delete", "true")()
				}
				adminCommand(t, ctx, admin, cmd)
			}()
		}
	}
	ready := false
	defer func() {
		if !ready {
			cleanup()
		}
	}()
	apply := func(cmd, remove map[string]any) { adminCommand(t, ctx, admin, cmd); undo = append(undo, remove) }
	apply(map[string]any{"prefix": "osd erasure-code-profile set", "name": pool, "profile": []string{"k=2", "m=2", "crush-failure-domain=osd"}}, map[string]any{"prefix": "osd erasure-code-profile rm", "name": pool})
	apply(map[string]any{"prefix": "osd crush rule create-erasure", "name": pool, "profile": pool}, map[string]any{"prefix": "osd crush rule rm", "name": pool})
	apply(map[string]any{"prefix": "osd pool create", "pool": pool, "pool_type": "erasure", "erasure_code_profile": pool, "rule": pool, "pg_num": 1, "pgp_num": 1, "autoscale_mode": "off"}, map[string]any{"prefix": "osd pool rm", "pool": pool, "pool2": pool, "yes_i_really_really_mean_it": true})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool set", "pool": pool, "var": "allow_ec_overwrites", "val": "true"})
	apply(map[string]any{"prefix": "fs add_data_pool", "fs_name": r.fs.Filesystem, "pool": pool}, map[string]any{"prefix": "fs rm_data_pool", "fs_name": r.fs.Filesystem, "pool": pool})
	ready = true
	return cleanup
}

func (r *mdsNativeRun) routeData(pool, object string) (recoveryPlacement, osd.Request) {
	p, err := mdsObjectPlacement(r.ctx, r.admin, pool, "gonative", object)
	if err != nil {
		r.t.Fatal(err)
	}
	return p, osd.Request{MapEpoch: p.Epoch, ClientIncarnation: 7, ModificationTime: osd.Time{Seconds: uint32(time.Now().Unix())}, Object: osd.Object{Pool: p.PoolID, Name: object, Namespace: "gonative", Hash: p.Hash}}
}

func (r *mdsNativeRun) moveData(pool string, connections *sync.Map) {
	const name = "go.transition.00000000"
	t, ctx := r.t, r.ctx
	p, req := r.routeData(pool, name)
	if len(p.Acting) != 1 {
		t.Fatal("single replica", p)
	}
	s := r.open(p.Primary)
	defer cleanuptest.Close(s)
	endpoint, _, _ := strings.Cut(strings.TrimPrefix(r.targets[p.Primary].Address, "v2:"), "/")
	socket, ok := connections.Load(endpoint)
	if !ok {
		t.Fatal("missing mutation connection", endpoint)
	}
	gate := socket.(*mdsHeldRead)
	gate.armed.Store(true)
	defer close(gate.release)
	req.Operations = []osd.Operation{{Code: osd.Create, Flags: osd.OperationFlags(1)}}
	wait, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := s.Request(wait, req); result <- err }()
	for i := 0; !r.dataObject(fmt.Sprintf("pending-%d", i), pool, "gonative", name).Exists; i++ {
		if i == 20 {
			t.Fatal("pending mutation not visible")
		}
		select {
		case err := <-result:
			t.Fatal("early result", err)
		default:
		}
	}
	// Keep the old OSD running for backfill. An explicit pg-upmap
	// would itself require the OSDMAP_PG_UPMAP feature on new sessions.
	ids := []string{fmt.Sprint(p.Primary)}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		adminCommand(t, cleanup, r.admin, map[string]any{"prefix": "osd in", "ids": ids})
	}()
	adminCommand(t, ctx, r.admin, map[string]any{"prefix": "osd out", "ids": ids})
	var next int32
	var after osd.Request
	for i := 0; ; i++ {
		now, request := r.routeData(pool, name)
		if now.Primary >= 0 && now.Primary != p.Primary && len(now.Acting) == 1 && len(now.Up) == 1 && now.Up[0] == now.Primary && now.Acting[0] == now.Primary && now.Epoch > p.Epoch && now.PGID == p.PGID {
			next = now.Primary
			after = request
			break
		}
		if i == 120 {
			t.Fatal("PG did not move", p, now)
		}
		time.Sleep(time.Second)
	}
	select {
	case err := <-result:
		t.Fatal("request no longer pending", err)
	default:
	}
	cancel()
	var unknown *messenger.OutcomeUnknownError
	if err := <-result; !errors.As(err, &unknown) {
		t.Fatal("pending mutation outcome", err)
	}
	fresh := r.open(next)
	defer cleanuptest.Close(fresh)
	after.ModificationTime = osd.Time{}
	after.Operations = []osd.Operation{{Code: osd.Stat}}
	if _, err := fresh.Request(ctx, after); err != nil {
		t.Fatal("new primary stat", err)
	}
	t.Logf("PG %s moved from osd.%d epoch %d to osd.%d epoch %d while CREATE pending, OutcomeUnknownError, STAT succeeded without resubmission", p.PGID, p.Primary, p.Epoch, next, after.MapEpoch)
}

// TestCephOSDErasureK2M2MDSRoleDataIntegration reuses a native file's opaque parent xattr
// in a private namespace on both CephFS data pools. The OSD history distinguishes
// the stock rank from the test rank. The stock layout belongs to the file,
// outside this backtrace-only write (v20.2.4 src/mds/CInode.cc and
// src/mds/PurgeQueue.cc). A separate CREATE loses its reply across a PG move.
//
//spec:live MDS daemon object traffic
//scenario:row mds-role.aes256k.ip4.container.osd-store-bluestore.osd-replicas-4.osd-profile-replicated-pg-v8.t-osderasurek2m2mdsroledata key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=mds-role-control,mds-role-data,mgr-daemon-control,mgr-peer-mds
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated owns a stock MDS and two data pools, marks one OSD out and back in
func TestCephOSDErasureK2M2MDSRoleDataIntegration(t *testing.T) {
	var connections sync.Map
	runMDSNative(t, func(conn net.Conn) net.Conn {
		c := &mdsHeldRead{Conn: conn, release: make(chan struct{})}
		connections.Store(conn.RemoteAddr().String(), c)
		return c
	}, func(r *mdsNativeRun) {
		ctx := r.ctx
		if len(r.targets) != 4 {
			t.Skip("requires the four OSD MDS data fixture")
		}
		if err := r.daemon.SetMessengerName(1); err != nil {
			t.Fatal(err)
		}
		pool := r.fs.Filesystem + "-data"
		ec := pool + "-ec"
		defer r.ecDataPool(ec)()
		histories := map[int32]func(...string) string{}
		for id := range r.targets {
			h := r.history(id)
			histories[id] = h
			defer h()
		}
		file := mdsRole(t, ctx, r.dir, "trace-file", "stock-file")
		var out struct{ Object string }
		if file.Error != "" || json.Unmarshal(file.Output, &out) != nil || out.Object == "" {
			t.Fatal("stock file", file.Error)
		}
		object := out.Object
		parent := r.dataObject("stock-parent", pool, "@", object).Xattrs["parent"]
		if len(parent) == 0 {
			t.Fatal("stock backtrace absent")
		}
		p, err := recoveryObjectPlacement(ctx, r.admin, pool, object)
		if err != nil {
			t.Fatal(err)
		}
		stock := fmt.Sprintf("osd_op(mds.0.%d:", r.stock.Incarnation)
		write := histories[p.Primary](stock, object, "create", "setxattr", "parent")
		if receipt := mdsRole(t, ctx, r.dir, "trace-unlink", "stock-unlink"); receipt.Error != "" {
			t.Fatal(receipt.Error)
		}
		remove := histories[p.Primary](stock, object, "delete")
		for _, target := range []string{pool, ec} {
			placement, req := r.routeData(target, object)
			s := r.open(placement.Primary)
			defer cleanuptest.Close(s)
			check := func(label, reference string, ops ...osd.Operation) {
				req.Operations = ops
				reply, err := s.Request(ctx, req)
				if err != nil {
					t.Fatal(target, label, err)
				}
				line := histories[placement.Primary](fmt.Sprintf("osd_op(mds.1.7:%d ", reply.Submission.Transaction), "gonative", object, label)
				// MOSDOp::print places the flag word immediately before the epoch.
				flags := func(description string) string {
					fields := strings.Fields(description)
					if len(fields) < 3 || !strings.HasPrefix(fields[len(fields)-1], "e") {
						t.Fatal("OSD trace", description)
					}
					return fields[len(fields)-2]
				}
				if flags(reference) != "ondisk+write+known_if_redirected+full_force+supports_pool_eio" || flags(line) != "ondisk+write+returnvec" {
					t.Fatal("write flags", reference, line)
				}
				if label == "setxattr" && (!strings.Contains(line, "create") || !strings.Contains(line, "parent")) {
					t.Fatal("backtrace operations", line)
				}
			}
			check("setxattr", write, osd.Operation{Code: osd.Create}, osd.Operation{Code: osd.SetXattr, Xattr: osd.XattrInput{Name: "parent"}, Data: parent})
			got := r.dataObject("backtrace-"+target, target, "gonative", object)
			if !got.Exists || !bytes.Equal(got.Xattrs["parent"], parent) {
				t.Fatal(target, "backtrace mismatch")
			}
			check("delete", remove, osd.Operation{Code: osd.Delete})
			if r.dataObject("deleted-"+target, target, "gonative", object).Exists {
				t.Fatal(target, "object remains")
			}
			t.Logf("%s independent parent read %d bytes and absence after delete", target, len(parent))
		}
		r.moveData(pool, &connections)
	})
}
