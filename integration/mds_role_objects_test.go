package integration_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"net/netip"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// nativeMDSRoleObject is the objects receipt of the mds-role control: one
// object as native librados and the rados CLI read it.
type nativeMDSRoleObject struct {
	Exists     bool              `json:"exists"`
	Size       uint64            `json:"size"`
	Data       []byte            `json:"data"`
	Xattrs     map[string][]byte `json:"xattrs"`
	Omap       map[string][]byte `json:"omap"`
	OmapHeader []byte            `json:"omap_header"`
}

// testControlForMDSRole returns the control directory of a fixture that
// admits the Go MDS daemon beside an owned filesystem, or skips.
func testControlForMDSRole(t *testing.T) string {
	t.Helper()
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" || os.Getenv("CEPH_MSGR_TEST_MGR_COUNT") != "2" || os.Getenv("CEPH_MSGR_TEST_OSD") != "1" {
		t.Skip("requires the disposable one-OSD two-MGR fixture")
	}
	requireUsableFixture(t, controlDir)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if answer, err := mgrPeerMDS(ctx, controlDir, "mds-role-mds-admission", "admission"); err != nil || !answer.Admitted {
		t.Skip("an owned MDS requires this test alone with fixture capability mgr-peer-mds", err)
	}
	if !mdsRole(t, ctx, controlDir, "mds-role-admission", "admission").Admitted {
		t.Skip("the Go MDS daemon requires this test alone with fixture capability mds-role-control")
	}
	return controlDir
}

func nativeMDSObject(t *testing.T, ctx context.Context, controlDir, label, pool, namespace, object string) nativeMDSRoleObject {
	t.Helper()
	receipt := mdsRole(t, ctx, controlDir, label, "objects", pool+":"+namespace+":"+object)
	var o nativeMDSRoleObject
	if receipt.Error != "" || json.Unmarshal(receipt.Objects, &o) != nil {
		t.Fatal("native object read", label, receipt.Error, string(receipt.Objects))
	}
	return o
}

// mdsObjectPlacement asks the MON for object's placement in namespace: the
// OSD hashes the namespace with the name (pg_pool_t::hash_key), so the hash
// of the same name outside the namespace would store a different object.
func mdsObjectPlacement(ctx context.Context, c *control.Client, pool, namespace, object string) (recoveryPlacement, error) {
	var p recoveryPlacement
	command, _ := json.Marshal(map[string]string{"prefix": "osd map", "pool": pool, "object": object, "nspace": namespace, "format": "json"})
	result, err := c.MonCommand(ctx, ceph.Command{JSON: command})
	if err != nil {
		return p, err
	}
	// The MON names a namespaced object <namespace>/<name>.
	if err := json.Unmarshal(result.Data, &p); err != nil || p.Epoch == 0 || p.Object != namespace+"/"+object || len(p.Acting) == 0 {
		return p, fmt.Errorf("native osd map output differs: %s", result.Data)
	}
	_, seed, ok := strings.Cut(p.RawPGID, ".")
	hash, err := strconv.ParseUint(seed, 16, 32)
	if !ok || err != nil || p.RawPGID != fmt.Sprintf("%d.%s", p.PoolID, seed) {
		return p, fmt.Errorf("native raw PG differs: %s", p.RawPGID)
	}
	p.Hash = uint32(hash)
	return p, nil
}

// omapValues decodes an OMAPGETVALS or OMAPGETVALSBYKEYS output: a native
// map<string, bufferlist>, followed by the page's more byte when page is set
// (test-only interpretation).
func omapValues(t *testing.T, data []byte, page bool) map[string][]byte {
	t.Helper()
	d := wire.NewDecoder(data)
	n := d.Count(8, 4096)
	out := make(map[string][]byte, n)
	for range n {
		k := d.String()
		out[k] = d.Bytes()
	}
	if page {
		d.Bool()
	}
	if err := d.Done(); err != nil {
		t.Fatal("omap output", err)
	}
	return out
}

// breakAfterWrite is a connection that closes itself once armed and a
// write of at least min bytes has completed: the frame reached the socket,
// so the OSD may have executed the request.
type breakAfterWrite struct {
	net.Conn
	armed *atomic.Bool
	min   int
}

func (b *breakAfterWrite) Write(p []byte) (int, error) {
	n, err := b.Conn.Write(p)
	if err == nil && len(p) >= b.min && b.armed.CompareAndSwap(true, false) {
		b.Conn.Close()
	}
	return n, err
}

// TestCephMDSRoleObjectTrafficIntegration runs the MDS role's object
// traffic (part 3, cephmsgr/mds_objects.go) against the stock OSD of the
// one-OSD fixture, in a scratch namespace of the metadata pool of the owned
// filesystem of mgr-peer-mds, as the internal/mdsrole contract's finite
// fixture names.
//
// Positive path: a Go MDS daemon authenticated as mds.<unique name> with the
// stock MDS caps opens an OSD session as MDS(<rank>) and writes
// journal-like objects (WriteFull, Create, Write, Zero, Truncate), a
// dirfrag-like object's omap (SetOmapHeader, SetOmapValues, RemoveOmapKeys)
// and a backtrace xattr, clears a second object's omap and deletes a third;
// it reads them back itself (Read, Stat, GetOmapValues, GetOmapValuesByKeys,
// GetOmapHeader, GetXattr) and runs a class call with a raw payload. Native
// librados and the rados CLI read the same bytes, omap, header and xattrs.
// The OSD's own dump_historic_ops shows every request as
// mds.<rank>.<incarnation>:<TID>, the identity the session's name, the
// request's ClientIncarnation and the TID give.
//
// Refusals: a key with only `osd allow r` gets -EPERM (-1) for a write, an
// OSDError and not an uncertain outcome; once `ceph osd blocklist add`
// names the daemon's address, a request carrying the new map epoch gets
// -EBLOCKLISTED (-108); after the entry is removed the daemon writes again.
// Connection loss: the connection is closed right after a write's frame
// reached the socket; the request ends with an OutcomeUnknownError, nothing
// is repeated, and the native reader records whether the OSD executed it.
//
// Pinned sources: ceph/ceph/blob/v20.2.4/src/messages/MOSDOp.h (get_reqid,
// print), ceph/ceph/blob/v20.2.4/src/osd/PrimaryLogPG.cc (do_op),
// ceph/ceph/blob/v20.2.4/src/osdc/Journaler.cc and
// ceph/ceph/blob/v20.2.4/src/mds/CDir.cc (the operations a stock MDS
// issues).
//
//scenario:row mds-role.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mdsroleobjects key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mds-role-control,mgr-daemon-control,mgr-peer-mds
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated owned MDS filesystem and keys; blocklists the Go MDS address; widens osd.0 op history; restores each
func TestCephMDSRoleObjectTrafficIntegration(t *testing.T) {
	controlDir := testControlForMDSRole(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	base := integrationOptions(t)
	var localMu sync.Mutex
	var local netip.Addr
	adminOptions := base
	adminOptions.EnableOSD = true
	adminOptions.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := base.DialContext(ctx, network, endpoint)
		if err == nil {
			if tcp, ok := conn.LocalAddr().(*net.TCPAddr); ok {
				localMu.Lock()
				local = tcp.AddrPort().Addr().Unmap()
				localMu.Unlock()
			}
		}
		return conn, err
	}
	admin, err := control.Dial(ctx, adminOptions)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	ttl := runningServiceTicketTTL(t, ctx, admin)

	started, err := mgrPeerMDS(ctx, controlDir, "mds-objects-start", "start")
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 6*time.Minute)
		defer stop()
		receipt, err := mgrPeerMDS(cleanup, controlDir, "mds-objects-finish", "finish")
		if err != nil || receipt.Error != "" || !receipt.Cleanup.Confirmed {
			t.Errorf("owned filesystem cleanup: %v %+v", err, receipt)
		}
	}()
	if err != nil || started.Error != "" || started.FSCID == 0 {
		t.Fatalf("owned filesystem: %v %+v", err, started)
	}
	var filesystems []struct {
		Name           string `json:"name"`
		MetadataPool   string `json:"metadata_pool"`
		MetadataPoolID int64  `json:"metadata_pool_id"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "fs ls", "format": "json"}), &filesystems); err != nil {
		t.Fatal(err)
	}
	index := slices.IndexFunc(filesystems, func(f struct {
		Name           string `json:"name"`
		MetadataPool   string `json:"metadata_pool"`
		MetadataPoolID int64  `json:"metadata_pool_id"`
	}) bool {
		return f.Name == started.Filesystem
	})
	if index < 0 {
		t.Fatal("owned filesystem not listed", filesystems)
	}
	pool, poolID := filesystems[index].MetadataPool, filesystems[index].MetadataPoolID

	name := fmt.Sprintf("gomdsobj%d", time.Now().UnixNano()%1_000_000)
	readOnly := name + "r"
	keys := map[string]ceph.Key{}
	for entity, caps := range map[string][]string{
		"mds." + name:     {"mon", "allow profile mds", "osd", "allow rwx", "mds", "allow", "mgr", "allow profile mds"},
		"mds." + readOnly: {"mon", "allow profile mds", "osd", "allow r", "mds", "allow", "mgr", "allow profile mds"},
	} {
		var created []struct {
			Key string `json:"key"`
		}
		if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": entity, "caps": caps, "format": "json"}), &created); err != nil || len(created) != 1 {
			t.Fatal("MDS credential", entity, err)
		}
		if keys[entity], err = ceph.ParseKey(created[0].Key); err != nil {
			t.Fatal(err)
		}
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			adminCommand(t, cleanup, admin, map[string]any{"prefix": "auth rm", "entity": entity})
		}()
	}
	localMu.Lock()
	host := local
	localMu.Unlock()
	var nonce [4]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	addresses := []cephmsgr.ManagerAddress{{Type: 2, Nonce: binary.LittleEndian.Uint32(nonce[:])&0x7fffffff | 1, Endpoint: netip.AddrPortFrom(host, 6800)}}
	var armed atomic.Bool
	options := func(entity string) cephmsgr.MDSDaemonOptions {
		return cephmsgr.MDSDaemonOptions{
			Monitors: base.Monitors, Identity: entity, Key: keys[entity], ConnectionMode: base.ConnectionMode,
			ExpectedFSID: base.ExpectedFSID, ServiceTicketTTL: ttl, Addresses: addresses,
			DialContext: func(ctx context.Context, network, endpoint string) (net.Conn, error) {
				conn, err := base.DialContext(ctx, network, endpoint)
				if err != nil {
					return nil, err
				}
				return &breakAfterWrite{Conn: conn, armed: &armed, min: 4096}, nil
			},
		}
	}

	var osdMap struct {
		Epoch uint32           `json:"epoch"`
		OSDs  []nativeOSDEntry `json:"osds"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd dump", "format": "json"}), &osdMap); err != nil || len(osdMap.OSDs) != 1 || osdMap.OSDs[0].OSD != 0 {
		t.Fatal("one-OSD map", err, osdMap)
	}
	var osdAddress string
	for _, a := range osdMap.OSDs[0].Addrs.Addrvec {
		if a.Type == "v2" {
			// The OSD refuses a CLIENT_IDENT whose target address (with
			// its nonce) is not one of its own.
			osdAddress = fmt.Sprintf("v2:%s/%d", a.Addr, a.Nonce)
		}
	}
	if osdAddress == "" {
		t.Fatal("osd.0 has no msgr2 address", osdMap.OSDs[0].Addrs.Addrvec)
	}
	target := cephmsgr.OSDTarget{ID: 0, Address: osdAddress}

	namespace := "go-mds-" + name
	const rank, incarnation = 1, 7
	route := func(object string) cephmsgr.OSDRequest {
		p, err := mdsObjectPlacement(ctx, admin, pool, namespace, object)
		if err != nil || p.PoolID != poolID {
			t.Fatal("placement", object, err, p)
		}
		return cephmsgr.OSDRequest{ClientIncarnation: incarnation, MapEpoch: p.Epoch, Object: cephmsgr.OSDObject{Pool: poolID, Name: object, Namespace: namespace, Hash: p.Hash}}
	}
	request := func(s *cephmsgr.MDSObjectSession, object string, ops ...cephmsgr.OSDOperation) (cephmsgr.OSDReply, error) {
		r := route(object)
		r.Operations = ops
		for _, op := range ops {
			if op.Code != cephmsgr.OSDRead && op.Code != cephmsgr.OSDStat && op.Code != cephmsgr.OSDGetXattr && op.Code != cephmsgr.OSDGetOmapValues &&
				op.Code != cephmsgr.OSDGetOmapValuesByKeys && op.Code != cephmsgr.OSDGetOmapHeader && op.Code != cephmsgr.OSDCall {
				r.ModificationTime = cephmsgr.OSDTime{Seconds: uint32(time.Now().Unix())}
			}
		}
		call, stop := context.WithTimeout(ctx, 30*time.Second)
		defer stop()
		return s.Request(call, r)
	}

	daemon, err := cephmsgr.DialMDSDaemon(ctx, options("mds."+name))
	if err != nil {
		t.Fatal(err)
	}
	defer daemon.Close()
	if err := daemon.SetMessengerName(rank); err != nil {
		t.Fatal(err)
	}
	s, err := daemon.OpenOSD(ctx, target)
	if err != nil {
		t.Fatal("MDS-role OSD session", err)
	}
	defer s.Close()
	t.Logf("mds.%s GID %d opened osd.0 %s as MDS(%d), features %#x", name, daemon.Identity().GlobalID, osdAddress, s.MessengerName(), s.Features())

	// The OSD keeps only the osd_op_history_size slowest recent requests
	// (OpHistory::cleanup), which the stock MDS's own writes fill; widen the
	// history on osd.0 for this test and restore the default, checked.
	adminOSD, err := cephmsgr.OpenOSD(ctx, admin, target)
	if err != nil {
		t.Fatal(err)
	}
	defer adminOSD.Close()
	osdCommand := func(ctx context.Context, command string) ([]byte, error) {
		r, err := adminOSD.Command(ctx, ceph.Command{JSON: []byte(command)})
		if err == nil && r.Code != 0 {
			err = fmt.Errorf("code %d: %s", r.Code, r.Message)
		}
		return r.Data, err
	}
	defer func() {
		restore, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if _, err := osdCommand(restore, `{"prefix":"config unset","var":"osd_op_history_size"}`); err != nil {
			t.Error("restore osd_op_history_size", err)
			return
		}
		got, err := osdCommand(restore, `{"prefix":"config get","var":"osd_op_history_size","format":"json"}`)
		var value map[string]string
		if err != nil || json.Unmarshal(got, &value) != nil || value["osd_op_history_size"] != "20" {
			t.Error("osd_op_history_size not restored", string(got), err)
		}
	}()
	if _, err := osdCommand(ctx, `{"prefix":"config set","var":"osd_op_history_size","val":["1000"]}`); err != nil {
		t.Fatal("widen osd_op_history_size", err)
	}

	header := bytes.Repeat([]byte("journal-header."), 4)
	entry := bytes.Repeat([]byte{0xa5, 0x00, 0x5a, 0xff}, 1024)
	var transactions []uint64
	must := func(what string) func(cephmsgr.OSDReply, error) cephmsgr.OSDReply {
		return func(reply cephmsgr.OSDReply, err error) cephmsgr.OSDReply {
			t.Helper()
			if err != nil {
				t.Fatal(what, err, reply.Code)
			}
			transactions = append(transactions, reply.Transaction)
			return reply
		}
	}
	must("journal header")(request(s, "go.400.00000000", cephmsgr.OSDOperation{Code: cephmsgr.OSDWriteFull, Length: uint64(len(header)), Data: header}))
	must("journal object")(request(s, "go.400.00000001",
		cephmsgr.OSDOperation{Code: cephmsgr.OSDCreate, Flags: cephmsgr.OSDOperationFlags(1)},
		cephmsgr.OSDOperation{Code: cephmsgr.OSDWrite, Offset: 0, Length: uint64(len(entry)), Data: entry},
		cephmsgr.OSDOperation{Code: cephmsgr.OSDWrite, Offset: 8192, Length: uint64(len(entry)), Data: entry}))
	must("journal zero and truncate")(request(s, "go.400.00000001",
		cephmsgr.OSDOperation{Code: cephmsgr.OSDZero, Offset: 16, Length: 32},
		cephmsgr.OSDOperation{Code: cephmsgr.OSDTruncate, Offset: 10240}))
	dirHeader := []byte{1, 2, 3, 0, 0xfe}
	must("dirfrag omap")(request(s, "go.10000000000.00000000",
		cephmsgr.OSDOperation{Code: cephmsgr.OSDCreate},
		cephmsgr.OSDOperation{Code: cephmsgr.OSDSetOmapHeader, Omap: cephmsgr.OSDOmapInput{Header: dirHeader}},
		cephmsgr.OSDOperation{Code: cephmsgr.OSDSetOmapValues, Omap: cephmsgr.OSDOmapInput{Entries: []cephmsgr.OSDOmapEntry{
			{Key: "a_head", Value: []byte("dentry-a")}, {Key: "b_head", Value: []byte("dentry-b")}, {Key: "c_head", Value: []byte{0, 1, 2}}}}}))
	must("dirfrag key removal")(request(s, "go.10000000000.00000000",
		cephmsgr.OSDOperation{Code: cephmsgr.OSDRemoveOmapKeys, Omap: cephmsgr.OSDOmapInput{Keys: []string{"b_head"}}}))
	backtrace := []byte("parent-backtrace-bytes")
	must("backtrace")(request(s, "go.10000000000.00000000",
		cephmsgr.OSDOperation{Code: cephmsgr.OSDSetXattr, Data: backtrace, Xattr: cephmsgr.OSDXattrInput{Name: "parent"}}))
	must("cleared omap")(request(s, "go.10000000001.00000000",
		cephmsgr.OSDOperation{Code: cephmsgr.OSDCreate},
		cephmsgr.OSDOperation{Code: cephmsgr.OSDSetOmapValues, Omap: cephmsgr.OSDOmapInput{Entries: []cephmsgr.OSDOmapEntry{{Key: "x", Value: []byte("y")}}}},
		cephmsgr.OSDOperation{Code: cephmsgr.OSDClearOmap}))
	must("removed object create")(request(s, "go.purge.00000000", cephmsgr.OSDOperation{Code: cephmsgr.OSDCreate}))
	must("removed object")(request(s, "go.purge.00000000", cephmsgr.OSDOperation{Code: cephmsgr.OSDDelete}))

	// The OSD's own record of the requests' identity. A completed op enters
	// the history through the OSD's history service thread, not at once, so
	// the history is read again until every request is in it.
	identity := regexp.MustCompile(`osd_op\(mds\.(\d+)\.(\d+):(\d+) `)
	seen := map[uint64]bool{}
	for attempt := 1; ; attempt++ {
		historic, err := adminOSD.Command(ctx, ceph.Command{JSON: []byte(`{"prefix":"dump_historic_ops"}`)})
		if err != nil {
			t.Fatal("dump_historic_ops", err)
		}
		var history struct {
			Ops []struct {
				Description string `json:"description"`
			} `json:"ops"`
		}
		if err := json.Unmarshal(historic.Data, &history); err != nil {
			t.Fatal("dump_historic_ops output", err)
		}
		clear(seen)
		for _, op := range history.Ops {
			if !strings.Contains(op.Description, namespace) {
				continue
			}
			m := identity.FindStringSubmatch(op.Description)
			if m == nil || m[1] != fmt.Sprint(rank) || m[2] != fmt.Sprint(incarnation) {
				t.Fatal("OSD request identity", op.Description)
			}
			var tid uint64
			fmt.Sscan(m[3], &tid)
			seen[tid] = true
		}
		missing := slices.DeleteFunc(slices.Clone(transactions), func(tid uint64) bool { return seen[tid] })
		if len(missing) == 0 && len(seen) == len(transactions) {
			break
		}
		if attempt == 40 {
			t.Fatal("requests missing from the OSD's op history", missing, len(seen), len(history.Ops))
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Logf("osd.0 dump_historic_ops: %d requests as mds.%d.%d:<TID>, TIDs %v", len(seen), rank, incarnation, slices.Sorted(func(yield func(uint64) bool) {
		for tid := range seen {
			if !yield(tid) {
				return
			}
		}
	}))

	// The daemon reads back what it wrote.
	read := must("journal read")(request(s, "go.400.00000001",
		cephmsgr.OSDOperation{Code: cephmsgr.OSDStat},
		cephmsgr.OSDOperation{Code: cephmsgr.OSDRead, Offset: 0, Length: 16384}))
	wantJournal := make([]byte, 10240)
	copy(wantJournal, entry)
	copy(wantJournal[8192:], entry)
	clear(wantJournal[16:48])
	if len(read.Operations) != 2 || !bytes.Equal(read.Operations[1].Data, wantJournal) {
		t.Fatal("Go read of the journal object differs", len(read.Operations))
	}
	omap := must("dirfrag read")(request(s, "go.10000000000.00000000",
		cephmsgr.OSDOperation{Code: cephmsgr.OSDGetOmapHeader, Omap: cephmsgr.OSDOmapInput{MaxOutputBytes: 4096}},
		cephmsgr.OSDOperation{Code: cephmsgr.OSDGetOmapValues, Omap: cephmsgr.OSDOmapInput{MaxEntries: 16, MaxOutputBytes: 4096}},
		cephmsgr.OSDOperation{Code: cephmsgr.OSDGetOmapValuesByKeys, Omap: cephmsgr.OSDOmapInput{Keys: []string{"c_head", "b_head"}, MaxOutputBytes: 4096}},
		cephmsgr.OSDOperation{Code: cephmsgr.OSDGetXattr, Xattr: cephmsgr.OSDXattrInput{Name: "parent", MaxOutputBytes: 4096}}))
	wantOmap := map[string][]byte{"a_head": []byte("dentry-a"), "c_head": {0, 1, 2}}
	if len(omap.Operations) != 4 || !bytes.Equal(omap.Operations[0].Data, dirHeader) ||
		fmt.Sprint(omapValues(t, omap.Operations[1].Data, true)) != fmt.Sprint(wantOmap) ||
		fmt.Sprint(omapValues(t, omap.Operations[2].Data, false)) != fmt.Sprint(map[string][]byte{"c_head": {0, 1, 2}}) ||
		!bytes.Equal(omap.Operations[3].Data, backtrace) {
		t.Fatal("Go read of the dirfrag object differs", omap.Operations)
	}
	call := must("class call")(request(s, "go.400.00000000",
		cephmsgr.OSDOperation{Code: cephmsgr.OSDCall, Data: []byte("MDS"), Class: cephmsgr.OSDClassInput{Class: "hello", Method: "say_hello", Mode: cephmsgr.OSDCallRead, MaxOutputBytes: 64}}))
	if string(call.Operations[0].Data) != "Hello, MDS!" {
		t.Fatal("class call output", call.Operations[0].Data)
	}

	// Native librados and the rados CLI read the same state.
	for _, o := range []struct {
		object string
		want   nativeMDSRoleObject
	}{
		{"go.400.00000000", nativeMDSRoleObject{Exists: true, Size: uint64(len(header)), Data: header, Omap: map[string][]byte{}}},
		{"go.400.00000001", nativeMDSRoleObject{Exists: true, Size: uint64(len(wantJournal)), Data: wantJournal, Omap: map[string][]byte{}}},
		{"go.10000000000.00000000", nativeMDSRoleObject{Exists: true, Data: []byte{}, Xattrs: map[string][]byte{"parent": backtrace}, Omap: wantOmap, OmapHeader: dirHeader}},
		{"go.10000000001.00000000", nativeMDSRoleObject{Exists: true, Data: []byte{}, Omap: map[string][]byte{}}},
		{"go.purge.00000000", nativeMDSRoleObject{}},
	} {
		got := nativeMDSObject(t, ctx, controlDir, "mds-objects-"+o.object, pool, namespace, o.object)
		if got.Exists != o.want.Exists || got.Size != o.want.Size || !bytes.Equal(got.Data, o.want.Data) || !bytes.Equal(got.OmapHeader, o.want.OmapHeader) ||
			fmt.Sprint(got.Omap) != fmt.Sprint(o.want.Omap) || len(got.Xattrs) != len(o.want.Xattrs) || !bytes.Equal(got.Xattrs["parent"], o.want.Xattrs["parent"]) {
			t.Fatalf("native read of %s differs: %+v", o.object, got)
		}
	}
	t.Logf("native librados read %d objects as the Go daemon wrote them in %s/%s", 5, pool, namespace)

	// A key with only `osd allow r` gets EPERM for a write.
	{
		// Another daemon has its own address vector (another nonce): the
		// OSD keeps one session per peer address vector and closes the
		// older one when another arrives from the same vector.
		roOptions := options("mds." + readOnly)
		roOptions.Addresses = []cephmsgr.ManagerAddress{addresses[0]}
		roOptions.Addresses[0].Nonce ^= 0x40000000
		ro, err := cephmsgr.DialMDSDaemon(ctx, roOptions)
		if err != nil {
			t.Fatal(err)
		}
		ro.SetMessengerName(rank)
		rs, err := ro.OpenOSD(ctx, target)
		if err != nil {
			t.Fatal("read-only MDS key OSD session", err)
		}
		reply, err := request(rs, "go.400.00000002", cephmsgr.OSDOperation{Code: cephmsgr.OSDWriteFull, Length: 1, Data: []byte{1}})
		var server *cephmsgr.OSDError
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &server) || server.Code != -1 || errors.As(err, &unknown) {
			t.Fatal("write with osd allow r", err, reply.Code)
		}
		if got := nativeMDSObject(t, ctx, controlDir, "mds-objects-eperm", pool, namespace, "go.400.00000002"); got.Exists {
			t.Fatal("refused write created the object")
		}
		read, err := request(rs, "go.400.00000000", cephmsgr.OSDOperation{Code: cephmsgr.OSDRead, Length: 4096})
		if err != nil || !bytes.Equal(read.Operations[0].Data, header) {
			t.Fatal("read with osd allow r", err)
		}
		t.Logf("mds.%s (osd allow r): write refused with %d, read allowed", readOnly, server.Code)
		rs.Close()
		ro.Close()
	}

	// A blocklisted address gets EBLOCKLISTED.
	addr := fmt.Sprintf("v2:%s/%d", addresses[0].Endpoint, addresses[0].Nonce)
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd blocklist", "blocklistop": "add", "addr": addr})
	unblocked := false
	defer func() {
		if !unblocked {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			adminCommand(t, cleanup, admin, map[string]any{"prefix": "osd blocklist", "blocklistop": "rm", "addr": addr})
		}
	}()
	var blocked cephmsgr.OSDReply
	ended := 0
	for attempt := 1; ; attempt++ {
		blocked, err = request(s, "go.400.00000003", cephmsgr.OSDOperation{Code: cephmsgr.OSDWriteFull, Length: 1, Data: []byte{2}})
		var server *cephmsgr.OSDError
		if errors.As(err, &server) && server.Code == cephmsgr.OSDBlocklisted {
			break
		}
		if attempt < 10 && errors.Is(err, cephmsgr.ErrMDSPeerExpired) && errors.Is(err, messenger.ErrNotSent) {
			// The session ended under the blocklist; the request was not
			// sent. Nothing is reopened automatically: the test opens a new
			// session, as a consumer would.
			ended++
			t.Logf("OSD session generation %d ended after osd blocklist add: %v", s.Generation(), err)
			if s, err = daemon.OpenOSD(ctx, target); err != nil {
				t.Fatal("OSD session while blocklisted", err)
			}
			defer s.Close()
			continue
		}
		if attempt == 10 || (err != nil && !errors.As(err, &server)) {
			t.Fatal("blocklisted write", err, blocked.Code)
		}
		time.Sleep(time.Second)
	}
	t.Logf("blocklisted: %d OSD sessions ended before the OSD answered", ended)
	t.Logf("after osd blocklist add %s: write refused with %d at map epoch %d", addr, blocked.Code, blocked.MapEpoch)
	if got := nativeMDSObject(t, ctx, controlDir, "mds-objects-blocklisted", pool, namespace, "go.400.00000003"); got.Exists {
		t.Fatal("blocklisted write created the object")
	}
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd blocklist", "blocklistop": "rm", "addr": addr})
	unblocked = true
	for attempt := 1; ; attempt++ {
		_, err = request(s, "go.400.00000003", cephmsgr.OSDOperation{Code: cephmsgr.OSDWriteFull, Length: 1, Data: []byte{2}})
		if err == nil {
			break
		}
		var server *cephmsgr.OSDError
		if attempt == 10 || !errors.As(err, &server) || server.Code != cephmsgr.OSDBlocklisted {
			t.Fatal("write after blocklist removal", err)
		}
		time.Sleep(time.Second)
	}

	// A second session of the same daemon to the same OSD replaces the
	// first: the OSD registers lossy sessions by peer address vector
	// (stateless_registered_server) and closes the existing one.
	lossy, err := daemon.OpenOSD(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-s.Done():
	case <-time.After(30 * time.Second):
		t.Fatal("the OSD kept two sessions of one address vector")
	}
	if _, err := request(s, "go.400.00000003", cephmsgr.OSDOperation{Code: cephmsgr.OSDStat}); !errors.Is(err, messenger.ErrNotSent) || !errors.Is(err, cephmsgr.ErrMDSPeerExpired) {
		t.Fatal("request on the replaced session", err)
	}
	t.Logf("OSD session generation %d replaced by generation %d: %v", s.Generation(), lossy.Generation(), s.Err())

	// Connection loss after a write's frame reached the socket.
	big := bytes.Repeat([]byte{0x3c}, 8192)
	armed.Store(true)
	reply, err := request(lossy, "go.400.00000004", cephmsgr.OSDOperation{Code: cephmsgr.OSDWriteFull, Length: uint64(len(big)), Data: big})
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &unknown) || reply.Submission.Transaction == 0 {
		t.Fatal("write lost after its frame was sent", err, reply.Submission)
	}
	<-lossy.Done()
	got := nativeMDSObject(t, ctx, controlDir, "mds-objects-lost", pool, namespace, "go.400.00000004")
	t.Logf("write TID %d lost after its frame: OutcomeUnknownError (%v); the native reader finds the object exists=%t size=%d", reply.Submission.Transaction, unknown.Cause, got.Exists, got.Size)
	if got.Exists && !bytes.Equal(got.Data, big) {
		t.Fatal("native state after the lost write is neither absent nor the write", got.Size)
	}
}
