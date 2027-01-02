package mds

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net/netip"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/alloctest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

var currentFormats ClientFormats

// serverTestFeatures is a client session with every bit the forms here
// depend on: FLOCK, MDSENC, EXPORT_PEER, MDS_INLINE_DATA, FS_BTIME/MSG_ADDR2
// and the SERVER_NAUTILUS mask.
const serverTestFeatures = featureFlock | featureMDSEnc | featureExportPeer | featureMDSInlineData | featureFSBTime | featureServerNautilus

// encodeInbound writes a ClientInbound as a client would send it: the
// reverse of DecodeClientInbound, used to build test inputs and to check
// that admitted inputs re-encode to the same bytes.
func encodeInbound(t testing.TB, in ClientInbound) message.Message {
	t.Helper()
	var m message.Message
	switch {
	case in.Session != nil:
		v := sessionVersion(*in.Session)
		m = message.Message{Type: ceph.ClientSessionMessage, Version: v, CompatVersion: 1, Front: encodeSessionFront(*in.Session)}
	case in.Reconnect != nil:
		r := in.Reconnect
		if r.Version == 3 {
			e := wire.Encoder{}
			encodeReconnectCaps(&e, r.Caps)
			m = message.Message{Type: ceph.ClientReconnectMessage, Version: 3, CompatVersion: 3, Data: e.Data}
		} else {
			var err error
			if m, err = EncodeReconnect(r.Caps, r.Realms, r.More); err != nil {
				t.Fatal(err)
			}
		}
	case in.Reclaim != nil:
		e := wire.Encoder{}
		e.String(in.Reclaim.UUID)
		e.U32(in.Reclaim.Flags)
		m = message.Message{Type: ceph.ClientReclaimMessage, Version: 1, CompatVersion: 1, Front: e.Data}
	case in.Request != nil:
		m = message.Message{Type: ceph.ClientRequestMessage, Version: 6, CompatVersion: 1,
			Front: encodeRequestFront(in.Request.ClientRequest, in.Request.HeadVersion), Data: in.Request.Data}
	case in.Caps != nil:
		m = EncodeCaps(*in.Caps, 0)
	case in.CapRelease != nil:
		var err error
		if m, err = EncodeCapRelease(in.CapRelease.Items, in.CapRelease.OSDEpochBarrier); err != nil {
			t.Fatal(err)
		}
	case in.Lease != nil:
		m = EncodeLease(*in.Lease)
	case in.Metrics != nil:
		e := wire.Encoder{}
		e.U32(uint32(len(in.Metrics.Updates)))
		for _, u := range in.Metrics.Updates {
			e.U32(u.Type)
			e.Struct(u.Version, u.Compat, u.Payload)
		}
		m = message.Message{Type: ceph.ClientMetricsMessage, Version: 1, CompatVersion: 1, Front: e.Data}
	default:
		t.Fatal("empty ClientInbound")
	}
	m.Transaction = in.TID
	m.Priority = 127
	return m
}

// A decoded request or capability does not retain its outer header.
// Rebuild the older trailers only when the input selected them.
func reencodeInbound(t testing.TB, in ClientInbound, version uint16) message.Message {
	t.Helper()
	m := encodeInbound(t, in)
	if in.Request != nil && version == 5 {
		m.Version = 5
		m.Front = bytes.TrimSuffix(m.Front, []byte(quincyFscryptTail))
	}
	if in.Caps != nil && version == 11 {
		m.Version = 11
		m.Front = encodeCapsFront(*in.Caps, 11)
	}
	return m
}

func sampleRequest(headVersion uint16) *cephmds.InboundRequest {
	r := &cephmds.InboundRequest{HeadVersion: headVersion, ClientRequest: cephmds.ClientRequest{
		OldestClientTID: 0x50, MDSMapEpoch: 9, Flags: cephmds.RequestFlagWantDentry, Retry: 3, Forward: 1, Op: cephmds.OpMkdir,
		CallerUID: 1000, CallerGID: 1001, Ino: 0x10000000009, OwnerUID: 1000, OwnerGID: 1001,
		Path:     cephmds.FilePath{Ino: 0x10000000000, Path: "newdir"},
		Releases: []cephmds.RequestRelease{{Ino: 0x10000000000, CapID: 0x7777, Caps: 5, Wanted: 1, Seq: 4, IssueSeq: 3, MSeq: 1, DentrySeq: 2, DentryName: "newdir"}},
		Stamp:    cephmds.Time{Seconds: 1700000700, Nanoseconds: 11}, GIDs: []uint64{1001, 1002}, AlternateName: []byte("alt"),
		FscryptAuth: []byte{1}, FscryptFile: []byte{2, 3}, Data: []byte("value"),
	}}
	r.Args[0] = 0xed
	if headVersion == 3 {
		r.OwnerUID, r.OwnerGID = 3000, 3001
	}
	if headVersion >= 2 {
		r.Retry = 300
	}
	return r
}

func sampleInbound() map[string]ClientInbound {
	flock := []byte{1, 0, 0, 0, 9, 9, 0, 0, 0, 0}
	caps := []cephmds.CapReconnect{
		{Ino: 0x10000000000, CapID: 0x7778, Issued: 1, SnapRealm: 1, PathBase: 1, Path: "dir", SnapFollows: NoSnap + 1},
		{Ino: 0x10000000001, CapID: 0x7777, Wanted: 4, Issued: 5, SnapRealm: 0x10000000000, PathBase: 0x10000000000, Path: "file", SnapFollows: 5, Flock: flock},
	}
	return map[string]ClientInbound{
		"session-open": {Session: &cephmds.ClientSession{Version: 7, Op: cephmds.SessionRequestOpen, Metadata: map[string]string{"entity_id": "admin", "root": "/"},
			SupportedFeatures: CephFSClientFeatures, MetricFlags: []byte{0xff, 3, 0, 0, 0, 0, 0, 0}, OldestClientTID: NoOldestClientTID}},
		"session-renewcaps": {Session: &cephmds.ClientSession{Version: 1, Op: cephmds.SessionRequestRenewCaps, Sequence: 5, OldestClientTID: NoOldestClientTID}},
		"reconnect-v5":      {Reconnect: &cephmds.InboundReconnect{Version: 5, Caps: caps, Realms: []cephmds.RealmReconnect{{Ino: 0x10000000000, Seq: 4, Parent: 1}}, More: true}},
		"reconnect-v3":      {Reconnect: &cephmds.InboundReconnect{Version: 3, Caps: caps}},
		"reclaim":           {Reclaim: &cephmds.Reclaim{UUID: "uuid", Flags: cephmds.ReclaimReset}},
		"request-v1":        {TID: 0x51, Request: sampleRequest(1)},
		"request-v2":        {TID: 0x52, Request: sampleRequest(2)},
		"request-v3":        {TID: 0x53, Request: sampleRequest(3)},
		"caps-flush": {TID: 77, Caps: &cephmds.Caps{Op: cephmds.CapOpFlush, Ino: 0x10000000001, CapID: 0x7777, Seq: 11, Caps: 0x55, Dirty: 0x100,
			Size: 20000, Layout: cephmds.FileLayout{StripeUnit: 4096, Pool: 3, PoolNamespace: "ns"}, Xattrs: []byte{0, 0, 0, 0},
			InlineVersion: ^uint64(0), Files: -1, Subdirs: -1, OldestFlushTID: 76}},
		"cap-release": {CapRelease: &cephmds.CapRelease{Items: []cephmds.CapItem{{Ino: 1, CapID: 2, MigrateSeq: 3, IssueSeq: 4}}, OSDEpochBarrier: 19}},
		"lease":       {Lease: &cephmds.Lease{Action: cephmds.LeaseRelease, Mask: 1, Ino: 0x10000000000, First: 2, Last: NoSnap + 1, Seq: 4, DentryName: "file"}},
		"metrics": {Metrics: &cephmds.ClientMetrics{Updates: []cephmds.ClientMetric{
			{Type: 0, Version: 1, Compat: 1, Payload: make([]byte, 24)}, {Type: 1, Version: 2, Compat: 1, Payload: make([]byte, 32)},
			{Type: 9, Version: 1, Compat: 1, Payload: make([]byte, 16)}}}},
	}
}

func TestDecodeClientInboundRoundTrip(t *testing.T) {
	for name, want := range sampleInbound() {
		t.Run(name, func(t *testing.T) {
			m := encodeInbound(t, want)
			got, known, err := DecodeClientInbound(m, serverTestFeatures, 0)
			if !known || err != nil {
				t.Fatal(known, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("decoded\n%+v\nwant\n%+v", got, want)
			}
			again := encodeInbound(t, got)
			if !bytes.Equal(again.Front, m.Front) || !bytes.Equal(again.Middle, m.Middle) || !bytes.Equal(again.Data, m.Data) {
				t.Fatal("re-encoding differs")
			}
			// The frame limit counts the 41-byte header with every segment.
			if _, _, err := DecodeClientInbound(m, serverTestFeatures, uint32(m.FrameSize())); err != nil {
				t.Fatal("exact frame limit", err)
			}
			if _, _, err := DecodeClientInbound(m, serverTestFeatures, uint32(m.FrameSize()-1)); !errors.Is(err, wire.ErrLimit) {
				t.Fatal("frame limit not enforced", err)
			}
		})
	}
}

func TestDecodeClientInboundUnknownType(t *testing.T) {
	for _, typ := range []uint16{ceph.ClientReplyMessage, ceph.ClientSnapMessage, ceph.MDSMapMessage, 0x7fff} {
		in, known, err := DecodeClientInbound(message.Message{Type: typ, Version: 1, CompatVersion: 1, Front: []byte{1}}, serverTestFeatures, 0)
		if known || err != nil || !reflect.DeepEqual(in, ClientInbound{}) {
			t.Fatal(typ, known, err)
		}
	}
}

func TestDecodeClientInboundRefusesOtherVersions(t *testing.T) {
	for name, in := range sampleInbound() {
		m := encodeInbound(t, in)
		// Exercise both sides of every admitted range and gaps inside it.
		headers := [][2]uint16{{m.Version, m.CompatVersion + 1}, {m.Version, 0}, {4, 1}, {2, 1}}
		switch m.Type {
		case ceph.ClientSessionMessage:
			headers = append(headers, [2]uint16{0, 1}, [2]uint16{6, 1}, [2]uint16{8, 1})
		case ceph.ClientRequestMessage:
			headers = append(headers, [2]uint16{7, 1})
		case ceph.ClientCapsMessage:
			headers = append(headers, [2]uint16{10, 1}, [2]uint16{14, 1})
		default:
			headers = append(headers, [2]uint16{m.Version - 1, m.CompatVersion}, [2]uint16{m.Version + 1, m.CompatVersion})
		}
		for _, h := range headers {
			if h == [2]uint16{m.Version, m.CompatVersion} {
				continue
			}
			other := m
			other.Version, other.CompatVersion = h[0], h[1]
			if _, _, err := DecodeClientInbound(other, serverTestFeatures, 0); !errors.Is(err, cephmds.ErrServerMessageVersion) || !errors.Is(err, wire.ErrVersion) {
				t.Fatal(name, h, err)
			}
		}
	}
}

func TestDecodeClientInboundFeatureForms(t *testing.T) {
	in := sampleInbound()
	for _, c := range []struct {
		name    string
		without uint64
	}{{"caps-flush", featureFlock}, {"caps-flush", featureExportPeer}, {"request-v3", featureFSBTime}, {"reconnect-v3", featureMDSEnc}} {
		m := encodeInbound(t, in[c.name])
		if _, _, err := DecodeClientInbound(m, serverTestFeatures&^c.without, 0); !errors.Is(err, cephmds.ErrServerMessageVersion) {
			t.Fatal(c.name, err)
		}
	}
	// v5 does not depend on MDSENC.
	if _, _, err := DecodeClientInbound(encodeInbound(t, in["reconnect-v5"]), serverTestFeatures&^featureMDSEnc, 0); err != nil {
		t.Fatal(err)
	}
	// Without MDS_INLINE_DATA the inline data is empty.
	caps := *in["caps-flush"].Caps
	if _, _, err := DecodeClientInbound(EncodeCaps(caps, 0), serverTestFeatures&^featureMDSInlineData, 0); err != nil {
		t.Fatal(err)
	}
	caps.InlineData = []byte("x")
	if _, _, err := DecodeClientInbound(EncodeCaps(caps, 0), serverTestFeatures&^featureMDSInlineData, 0); !errors.Is(err, cephmds.ErrServerMessageContent) {
		t.Fatal(err)
	}
}

func TestDecodeClientInboundRefusesContent(t *testing.T) {
	in := sampleInbound()
	mutate := func(name string, f func(m *message.Message)) message.Message {
		m := encodeInbound(t, in[name])
		m.Front, m.Data = bytes.Clone(m.Front), bytes.Clone(m.Data)
		f(&m)
		return m
	}
	empty7 := wire.Encoder{}
	empty7.Raw(make([]byte, SessionHeadBytes))
	empty7.U32(0) // metadata
	empty7.U32(0) // supported_features
	empty7.Struct(1, 1, []byte{0, 0, 0, 0})
	empty7.U32(0) // flags
	empty7.U32(0) // cap_auths
	empty7.U64(NoOldestClientTID)
	unsorted := wire.Encoder{}
	unsorted.Raw(make([]byte, SessionHeadBytes))
	unsorted.U32(2)
	unsorted.String("b")
	unsorted.String("1")
	unsorted.String("a")
	unsorted.String("2")
	// Append a valid extended trailer so key order is the only defect.
	const metadataCountBytes = 4
	unsorted.Raw(empty7.Data[SessionHeadBytes+metadataCountBytes:])
	capsWith := func(f func(c *cephmds.Caps)) message.Message {
		c := *in["caps-flush"].Caps
		f(&c)
		return EncodeCaps(c, 0)
	}
	const (
		headVersion     = 0
		legacyRetry     = 18
		releaseCount    = 20
		structLength    = 2 + 8 + 4 + 4 + 1 + 1 + 2 + 4 + 4 + 4 + 8 + cephmds.RequestArgsBytes + 8
		metricCountHigh = 3
		metricType      = 4
		metricVersion   = 8
		releaseItems    = 0
	)
	refused := map[string]message.Message{
		"session v7 without metadata or features": {Type: ceph.ClientSessionMessage, Version: 7, CompatVersion: 1, Front: empty7.Data},
		"session unsorted metadata":               {Type: ceph.ClientSessionMessage, Version: 7, CompatVersion: 1, Front: unsorted.Data},
		"session partial bitset block": mutate("session-open", func(m *message.Message) {
			s := *in["session-open"].Session
			s.SupportedFeatures = []byte{1, 2, 3}
			m.Front = encodeSessionFront(s)
		}),
		"request head v4":        mutate("request-v3", func(m *message.Message) { m.Front[headVersion] = 4 }),
		"request head v0":        mutate("request-v3", func(m *message.Message) { m.Front[headVersion] = 0 }),
		"request struct_len":     mutate("request-v3", func(m *message.Message) { m.Front[structLength]++ }),
		"request legacy retry":   mutate("request-v2", func(m *message.Message) { m.Front[legacyRetry]++ }),
		"request trailing":       mutate("request-v1", func(m *message.Message) { m.Front = append(m.Front, 0) }),
		"request releases bound": mutate("request-v1", func(m *message.Message) { binary.LittleEndian.PutUint16(m.Front[releaseCount:], 0xffff) }),
		"reconnect v3 realms": mutate("reconnect-v3", func(m *message.Message) {
			m.Data = append(m.Data, make([]byte, 24)...)
		}),
		"reconnect v3 unordered": mutate("reconnect-v3", func(m *message.Message) {
			c := in["reconnect-v3"].Reconnect.Caps
			e := wire.Encoder{}
			encodeReconnectCaps(&e, []cephmds.CapReconnect{c[1], c[0]})
			m.Data = e.Data
		}),
		"reconnect front":    mutate("reconnect-v5", func(m *message.Message) { m.Front = []byte{0} }),
		"metric type 10":     mutate("metrics", func(m *message.Message) { m.Front[metricType] = 10 }),
		"metric version":     mutate("metrics", func(m *message.Message) { m.Front[metricVersion] = 2 }),
		"metric count":       mutate("metrics", func(m *message.Message) { m.Front[metricCountHigh] = 0x10 }),
		"caps cas hash":      capsWith(func(c *cephmds.Caps) { c.Layout.CASHash = 1 }),
		"caps negative pool": capsWith(func(c *cephmds.Caps) { c.Layout.Pool = -1 }),
		"caps export padding": func() message.Message {
			m := EncodeCaps(cephmds.Caps{Op: cephmds.CapOpExport, Peer: cephmds.CapPeer{MDS: 1}}, 0)
			m.Front[capsHeadBytes+capPeerBytes] = 1
			return m
		}(),
		"reclaim trailing":  mutate("reclaim", func(m *message.Message) { m.Front = append(m.Front, 0) }),
		"lease short":       mutate("lease", func(m *message.Message) { m.Front = m.Front[:10] }),
		"cap release count": mutate("cap-release", func(m *message.Message) { m.Front[releaseItems] = 9 }),
	}
	for name, m := range refused {
		got, known, err := DecodeClientInbound(m, serverTestFeatures, 0)
		if !known || got != (ClientInbound{}) || !errors.Is(err, message.ErrFrame) {
			t.Fatalf("%s: known %v, inbound %+v, error %v", name, known, got, err)
		}
		want := cephmds.ErrServerMessageContent
		switch name {
		case "session v7 without metadata or features", "request head v4", "request head v0":
			want = cephmds.ErrServerMessageVersion
		case "reconnect front":
			if errors.Is(err, cephmds.ErrServerMessageContent) || errors.Is(err, cephmds.ErrServerMessageVersion) {
				t.Fatalf("reconnect front must fail the segment check: %v", err)
			}
			continue
		}
		if !errors.Is(err, want) {
			t.Fatalf("%s: got %v, want %v", name, err, want)
		}
		switch name {
		case "session unsorted metadata":
			want = ErrSession
		case "request releases bound", "metric count", "cap release count":
			want = wire.ErrLimit
		case "caps export padding":
			want = cephmds.ErrRequest
		default:
			continue
		}
		if !errors.Is(err, want) {
			t.Fatalf("%s: missing cause %v in %v", name, want, err)
		}
	}
}

func TestCheckReconnectVersion(t *testing.T) {
	multi := []byte{0, 0x10, 0, 0, 0, 0, 0, 0}
	if CheckReconnectVersion(5, multi) != nil || CheckReconnectVersion(3, nil) != nil || CheckReconnectVersion(3, []byte{0xff, 0xef}) != nil {
		t.Fatal("admitted version refused")
	}
	for _, c := range []struct {
		v        uint16
		features []byte
	}{{3, multi}, {5, nil}, {4, multi}, {2, nil}} {
		if err := CheckReconnectVersion(c.v, c.features); !errors.Is(err, cephmds.ErrServerMessageVersion) {
			t.Fatal(c, err)
		}
	}
}

func sampleOutbound() map[string]cephmds.ClientOutbound {
	return map[string]cephmds.ClientOutbound{
		"session-open": {Session: &cephmds.ClientSession{Op: cephmds.SessionOpen, SupportedFeatures: CephFSClientFeatures, MetricFlags: []byte{0xff, 3, 0, 0, 0, 0, 0, 0},
			CapAuths:        []cephmds.CapAuth{{UID: -1, GIDs: []uint32{1, 2}, Path: "volumes", FilesystemName: "cephfs", RootSquash: true, Readable: true}},
			OldestClientTID: NoOldestClientTID}},
		"session-recall": {Session: &cephmds.ClientSession{Op: cephmds.SessionRecallState, MaxCaps: 100, OldestClientTID: NoOldestClientTID}},
		"session-reject": {Session: &cephmds.ClientSession{Op: cephmds.SessionReject, Metadata: map[string]string{"error_string": "blocklisted"}, Flags: cephmds.SessionFlagBlocklisted, OldestClientTID: NoOldestClientTID}},
		"reply": {TID: 0x53, Reply: &cephmds.ClientReply{ReplyHead: cephmds.ReplyHead{Op: cephmds.OpMkdir, Result: -2, MDSMapEpoch: 9, Safe: true, IsTarget: true},
			Trace: []byte("trace"), Extra: []byte("extra"), Snap: []byte("snap")}},
		"forward": {TID: 0x53, Forward: &cephmds.RequestForward{DestinationMDS: 1, Forward: 2, MustResend: true}},
		"caps-grant": {Caps: &cephmds.Caps{Op: cephmds.CapOpGrant, Ino: 0x10000000001, Realm: 0x10000000000, CapID: 0x7777, Seq: 11, Caps: 0x55,
			Layout:    cephmds.FileLayout{StripeUnit: 4194304, StripeCount: 1, ObjectSize: 4194304, Pool: 2, PoolNamespace: "ns"},
			SnapTrace: []byte{1, 2}, Xattrs: []byte{0, 0, 0, 0}, Flock: []byte{0, 0, 0, 0, 0, 0, 0, 0}, InlineVersion: 6, InlineData: []byte("inline"),
			Files: 6, Subdirs: 7, FscryptAuth: []byte{0xaa}}},
		"caps-import":   {Caps: &cephmds.Caps{Op: cephmds.CapOpImport, Ino: 1, CapID: 2, Peer: cephmds.CapPeer{CapID: 3, IssueSeq: 4, MSeq: 5, MDS: 1, Flags: 1}, Files: -1, Subdirs: -1}},
		"caps-export":   {Caps: &cephmds.Caps{Op: cephmds.CapOpExport, Ino: 1, CapID: 2, Peer: cephmds.CapPeer{CapID: 3, IssueSeq: 4, MSeq: 5, MDS: 1, Flags: 1}, Files: -1, Subdirs: -1}},
		"caps-flushack": {TID: 77, Caps: &cephmds.Caps{Op: cephmds.CapOpFlushAck, Ino: 1, CapID: 2, Dirty: 0x100, Files: -1, Subdirs: -1}},
		"lease":         {Lease: &cephmds.Lease{Action: cephmds.LeaseRevoke, Mask: 1, Ino: 0x10000000000, First: 2, Last: NoSnap + 1, Seq: 4, DentryName: "file"}},
		"snap":          {Snap: &cephmds.Snap{Op: cephmds.SnapOpSplit, Split: 5, SplitInos: []uint64{6, 7}, SplitRealms: []uint64{8}, Trace: []byte("trace")}},
		"quota":         {Quota: &cephmds.Quota{Ino: 1, RCTime: cephmds.Time{Seconds: 1, Nanoseconds: 2}, RBytes: 3, RFiles: 4, RSubdirs: 5, MaxBytes: 6, MaxFiles: 7}},
		"reclaim-reply": {ReclaimReply: &cephmds.ReclaimReply{Result: 0, Epoch: 42, Addresses: []ceph.Address{
			{Type: 2, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.9:6800")},
			{Type: 1, Nonce: 78, Endpoint: netip.MustParseAddrPort("[2001:db8::9]:6801")}}}},
	}
}

// decodeOutbound reads an outbound message with the CLIENT-side decoders,
// independently of the encoders under test.
func decodeOutbound(t *testing.T, m message.Message) cephmds.ClientOutbound {
	t.Helper()
	o := cephmds.ClientOutbound{TID: m.Transaction}
	var err error
	switch m.Type {
	case ceph.ClientSessionMessage:
		var s cephmds.ClientSession
		s, err = DecodeClientSession(m, 0)
		if len(s.Metadata) == 0 {
			s.Metadata = nil
		}
		if len(s.CapAuths) == 0 {
			s.CapAuths = nil
		}
		s.SupportedFeatures, s.MetricFlags = cloneOrNil(s.SupportedFeatures), cloneOrNil(s.MetricFlags)
		o.Session = &s
	case ceph.ClientReplyMessage:
		var r cephmds.ClientReply
		r, err = DecodeClientReply(m, 0)
		o.Reply = &r
	case ceph.ClientRequestForwardMessage:
		var f cephmds.RequestForward
		f, err = DecodeRequestForward(m, 0)
		o.Forward = &f
	case ceph.ClientCapsMessage:
		var c cephmds.Caps
		c, err = DecodeCaps(m, 0)
		o.Caps = &c
	case ceph.ClientLeaseMessage:
		var l cephmds.Lease
		l, err = DecodeLease(m, 0)
		o.Lease = &l
	case ceph.ClientSnapMessage:
		var s cephmds.Snap
		s, err = DecodeSnap(m, 0)
		o.Snap = &s
	case ceph.ClientQuotaMessage:
		var q cephmds.Quota
		q, err = DecodeQuota(m, 0)
		o.Quota = &q
	case ceph.ClientReclaimReplyMessage:
		var r cephmds.ReclaimReply
		r, err = DecodeReclaimReply(m, 0)
		o.ReclaimReply = &r
	default:
		t.Fatal("unexpected type", m.Type)
	}
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func TestEncodeClientOutboundRoundTrip(t *testing.T) {
	headers := map[uint16][2]uint16{ceph.ClientReplyMessage: {1, 1}, ceph.ClientRequestForwardMessage: {1, 1}, ceph.ClientCapsMessage: {12, 1},
		ceph.ClientLeaseMessage: {1, 1}, ceph.ClientSnapMessage: {1, 1}, ceph.ClientQuotaMessage: {1, 1}, ceph.ClientReclaimReplyMessage: {1, 1}}
	for name, o := range sampleOutbound() {
		t.Run(name, func(t *testing.T) {
			m, err := currentFormats.EncodeClientOutbound(o, serverTestFeatures, 0)
			if err != nil {
				t.Fatal(err)
			}
			want, ok := headers[m.Type]
			if m.Type == ceph.ClientSessionMessage {
				want, ok = [2]uint16{sessionVersion(*o.Session), 1}, true
			}
			if !ok || m.Version != want[0] || m.CompatVersion != want[1] || m.Priority != 127 || m.Transaction != o.TID {
				t.Fatal("envelope", m.Type, m.Version, m.CompatVersion, m.Priority, m.Transaction)
			}
			got := decodeOutbound(t, m)
			if got.Session != nil {
				got.Session.Version = 0
			}
			if !reflect.DeepEqual(got, o) {
				t.Fatalf("decoded\n%+v\nwant\n%+v", got, o)
			}
			if _, err := currentFormats.EncodeClientOutbound(o, serverTestFeatures, uint32(m.FrameSize())); err != nil {
				t.Fatal("exact frame limit", err)
			}
			if _, err := currentFormats.EncodeClientOutbound(o, serverTestFeatures, uint32(m.FrameSize()-1)); !errors.Is(err, cephmds.ErrServerMessageContent) || !errors.Is(err, wire.ErrLimit) {
				t.Fatal("frame limit not enforced", err)
			}
		})
	}
}

func TestEncodeClientOutboundRefusals(t *testing.T) {
	out := sampleOutbound()
	if _, err := currentFormats.EncodeClientOutbound(cephmds.ClientOutbound{}, serverTestFeatures, 0); !errors.Is(err, cephmds.ErrServerMessageContent) {
		t.Fatal(err)
	}
	two := out["reply"]
	two.Lease = out["lease"].Lease
	if _, err := currentFormats.EncodeClientOutbound(two, serverTestFeatures, 0); !errors.Is(err, cephmds.ErrServerMessageContent) {
		t.Fatal(err)
	}
	withTID := out["lease"]
	withTID.TID = 1
	if _, err := currentFormats.EncodeClientOutbound(withTID, serverTestFeatures, 0); !errors.Is(err, cephmds.ErrServerMessageContent) {
		t.Fatal(err)
	}
	grant := *out["caps-grant"].Caps
	for name, c := range map[string]struct {
		o        cephmds.ClientOutbound
		features uint64
		version  bool
	}{
		"caps without FLOCK":         {cephmds.ClientOutbound{Caps: &grant}, serverTestFeatures &^ featureFlock, true},
		"caps without EXPORT_PEER":   {cephmds.ClientOutbound{Caps: &grant}, serverTestFeatures &^ featureExportPeer, true},
		"caps inline without INLINE": {cephmds.ClientOutbound{Caps: &grant}, serverTestFeatures &^ featureMDSInlineData, false},
		"reclaim reply without ADDR2": {cephmds.ClientOutbound{ReclaimReply: out["reclaim-reply"].ReclaimReply},
			serverTestFeatures &^ featureMsgAddr2, true},
		"reclaim reply without NAUTILUS": {cephmds.ClientOutbound{ReclaimReply: out["reclaim-reply"].ReclaimReply},
			serverTestFeatures &^ (1 << 28), true},
		"reclaim reply unset address": {cephmds.ClientOutbound{ReclaimReply: &cephmds.ReclaimReply{Addresses: []ceph.Address{{Type: 2}}}}, serverTestFeatures, false},
		"forward without resend":      {cephmds.ClientOutbound{Forward: &cephmds.RequestForward{DestinationMDS: 1}}, serverTestFeatures, false},
		"session v1 with flags":       {cephmds.ClientOutbound{Session: &cephmds.ClientSession{Op: cephmds.SessionReject, Flags: cephmds.SessionFlagBlocklisted}}, serverTestFeatures, false},
		"session v1 with cap auths":   {cephmds.ClientOutbound{Session: &cephmds.ClientSession{Op: cephmds.SessionOpen, CapAuths: []cephmds.CapAuth{{}}}}, serverTestFeatures, false},
		"session zero features":       {cephmds.ClientOutbound{Session: &cephmds.ClientSession{Op: cephmds.SessionOpen, SupportedFeatures: make([]byte, 8)}}, serverTestFeatures, false},
		"session partial bitset":      {cephmds.ClientOutbound{Session: &cephmds.ClientSession{Op: cephmds.SessionOpen, SupportedFeatures: []byte{1}}}, serverTestFeatures, false},
		"session wrong version":       {cephmds.ClientOutbound{Session: &cephmds.ClientSession{Version: 7, Op: cephmds.SessionRenewCaps}}, serverTestFeatures, true},
		"caps legacy layout":          {cephmds.ClientOutbound{Caps: &cephmds.Caps{Op: cephmds.CapOpGrant, Layout: cephmds.FileLayout{Unused: 1}}}, serverTestFeatures, false},
		"caps export with size":       {cephmds.ClientOutbound{Caps: &cephmds.Caps{Op: cephmds.CapOpExport, Size: 1}}, serverTestFeatures, false},
		"caps grant with peer":        {cephmds.ClientOutbound{Caps: &cephmds.Caps{Op: cephmds.CapOpGrant, Peer: cephmds.CapPeer{MDS: 1}}}, serverTestFeatures, false},
	} {
		_, err := currentFormats.EncodeClientOutbound(c.o, c.features, 0)
		if c.version && !errors.Is(err, cephmds.ErrServerMessageVersion) || !c.version && !errors.Is(err, cephmds.ErrServerMessageContent) {
			t.Fatal(name, err)
		}
	}
	// A version-1 session admits the native default oldest client TID or 0.
	for _, tid := range []uint64{0, NoOldestClientTID} {
		if _, err := EncodeServerSession(cephmds.ClientSession{Op: cephmds.SessionStale, OldestClientTID: tid}, 0); err != nil {
			t.Fatal(err)
		}
	}
	// Inline data without MDS_INLINE_DATA is fine once empty.
	grant.InlineData = nil
	if _, err := currentFormats.EncodeServerCaps(grant, 0, serverTestFeatures&^featureMDSInlineData, 0); err != nil {
		t.Fatal(err)
	}
}

// The MClientSession preflight counts the whole front, so content past the
// frame limit in any trailer field is refused before the front, or a copy
// of any field, is built.
func TestEncodeServerSessionRefusesBeforeBuilding(t *testing.T) {
	open := cephmds.ClientSession{Op: cephmds.SessionOpen, SupportedFeatures: CephFSClientFeatures, MetricFlags: []byte{0xff, 3, 0, 0, 0, 0, 0, 0},
		Metadata: map[string]string{"error_string": "x", "a": "bc"}, Flags: 1, OldestClientTID: NoOldestClientTID,
		CapAuths: []cephmds.CapAuth{{UID: 1, GIDs: []uint32{1, 2, 3}, Path: "/p", FilesystemName: "fs", Readable: true}, {}}}
	for _, s := range []cephmds.ClientSession{open, {Op: cephmds.SessionStale, OldestClientTID: NoOldestClientTID}} {
		if got, want := sessionFrontSize(s), len(encodeSessionFront(s)); got != uint64(want) {
			t.Fatalf("front size %d, encoded %d", got, want)
		}
	}
	const big = 16 << 20
	path := strings.Repeat("p", big)
	refusedWithoutCopy := func(name string, encode func() error) {
		t.Helper()
		var err error
		measured := alloctest.Bytes(1, func() { err = encode() })
		if !errors.Is(err, cephmds.ErrServerMessageContent) || !errors.Is(err, wire.ErrLimit) {
			t.Fatal(name, err)
		}
		if allocated := measured; allocated > 64<<10 {
			t.Fatalf("%s: %d bytes allocated before the refusal", name, allocated)
		}
	}
	// The other preflights count string fields without copying them.
	grant := *sampleOutbound()["caps-grant"].Caps
	grant.Layout.PoolNamespace = path
	refusedWithoutCopy("caps pool namespace", func() error {
		_, err := currentFormats.EncodeServerCaps(grant, 0, serverTestFeatures, 4096)
		return err
	})
	refusedWithoutCopy("lease dentry", func() error {
		_, err := EncodeServerLease(cephmds.Lease{DentryName: path}, 4096)
		return err
	})
	for name, s := range map[string]cephmds.ClientSession{
		"cap auth path":    {Op: cephmds.SessionOpen, SupportedFeatures: CephFSClientFeatures, CapAuths: []cephmds.CapAuth{{Path: path}}},
		"cap auth fs name": {Op: cephmds.SessionOpen, SupportedFeatures: CephFSClientFeatures, CapAuths: []cephmds.CapAuth{{FilesystemName: path}}},
		"cap auth GIDs":    {Op: cephmds.SessionOpen, SupportedFeatures: CephFSClientFeatures, CapAuths: []cephmds.CapAuth{{GIDs: make([]uint32, 2000)}}},
		"metadata value":   {Op: cephmds.SessionOpen, Metadata: map[string]string{"error_string": path}},
	} {
		refusedWithoutCopy(name, func() error {
			_, err := EncodeServerSession(s, 4096)
			return err
		})
	}
}

func TestOlderClientOutboundRefusesUnsupportedFields(t *testing.T) {
	f := ClientFormats{Session5: true, Caps11: true}
	id := uint64(0)
	for name, o := range map[string]cephmds.ClientOutbound{
		"cap auths":      {Session: &cephmds.ClientSession{SupportedFeatures: ClientFeatures, CapAuths: []cephmds.CapAuth{{}}}},
		"oldest TID":     {Session: &cephmds.ClientSession{SupportedFeatures: ClientFeatures, OldestClientTID: 17}},
		"fscrypt auth":   {Caps: &cephmds.Caps{FscryptAuth: []byte{1}}},
		"fscrypt file":   {Caps: &cephmds.Caps{FscryptFile: []byte{2}}},
		"subvolume zero": {Caps: &cephmds.Caps{SubvolumeID: &id}},
	} {
		if _, err := currentFormats.EncodeClientOutbound(o, serverTestFeatures, 0); err != nil {
			t.Fatal(name, "current client", err)
		}
		if got, err := f.EncodeClientOutbound(o, serverTestFeatures, 0); !errors.Is(err, cephmds.ErrServerMessageContent) || !reflect.DeepEqual(got, message.Message{}) {
			t.Fatal(name, got, err)
		}
	}
	for _, bit := range []uint64{featureFlock, featureExportPeer} {
		if _, err := f.EncodeServerCaps(cephmds.Caps{}, 0, serverTestFeatures&^bit, 0); !errors.Is(err, cephmds.ErrServerMessageVersion) {
			t.Fatal("legacy caps without required feature", bit, err)
		}
	}
	open := cephmds.ClientSession{Version: 7, SupportedFeatures: ClientFeatures}
	if _, err := f.EncodeClientOutbound(cephmds.ClientOutbound{Session: &open}, serverTestFeatures, 0); !errors.Is(err, cephmds.ErrServerMessageVersion) {
		t.Fatal("incompatible explicit session version", err)
	}
}
