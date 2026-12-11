package mds

import (
	"bytes"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"reflect"
	"testing"
)

// The CLIENT-side native vectors (mds-session-, mds-request-,
// mds-reconnect- and mds-caps-native-*, each checked against its retained
// provenance by its own tests) already hold, in the direction an accepting
// MDS needs, the messages a stock client sends (session request-open,
// request-renewcaps and request-close; request heads of version 3; reconnect
// 5/4; caps UPDATE with a flush TID; cap release; lease release) and those a
// stock MDS sends (session open, reject, renewcaps, recall-state and stale;
// the replies and the forward; caps GRANT, EXPORT, IMPORT and FLUSH_ACK;
// lease revoke; snap split; quota), all encoded with features that include
// FLOCK, EXPORT_PEER and MDS_INLINE_DATA where they matter. The tests below
// use them unchanged; mds-server-native-provenance.json holds the rest.

// TestDecodeClientInboundExistingNativeVectors decodes the stock client's
// messages with DecodeClientInbound, compares the result with the
// independent CLIENT-side verification decoders, and re-encodes it to the
// native bytes.
func TestDecodeClientInboundExistingNativeVectors(t *testing.T) {
	type vector struct {
		m     message.Message
		check func(ClientInbound) bool
	}
	vectors := map[string]vector{}
	for name, version := range map[string]uint16{"request-open": 7, "request-renewcaps": 1, "request-close": 1} {
		m := nativeSessionMessage(t, "mds-session-native-"+name, version)
		want, err := DecodeClientSession(m, 0)
		if err != nil {
			t.Fatal(err)
		}
		vectors["session-"+name] = vector{m, func(in ClientInbound) bool {
			got := *in.Session
			return got.Version == version && got.Op == want.Op && got.Sequence == want.Sequence &&
				reflect.DeepEqual(cloneOrNil(got.SupportedFeatures), cloneOrNil(want.SupportedFeatures)) && len(got.Metadata) == len(want.Metadata)
		}}
	}
	for _, name := range []string{"request-lookup", "request-mkdir-release", "request-rename"} {
		m := nativeRequestMessage(t, "mds-request-native-"+name, ceph.ClientRequestMessage, 6)
		want, err := DecodeClientRequest(m, 0)
		if err != nil {
			t.Fatal(err)
		}
		vectors[name] = vector{m, func(in ClientInbound) bool {
			return in.Request.HeadVersion == 3 && reflect.DeepEqual(in.Request.ClientRequest, want) && in.TID == m.Transaction
		}}
	}
	for _, name := range []string{"reconnect-empty", "reconnect-more", "reconnect-two-caps"} {
		m := nativeReconnectMessage(t, "mds-reconnect-native-"+name)
		caps, realms, more, err := DecodeReconnect(m, 0)
		if err != nil {
			t.Fatal(err)
		}
		vectors[name] = vector{m, func(in ClientInbound) bool {
			r := in.Reconnect
			return r.Version == 5 && reflect.DeepEqual(r.Caps, caps) && reflect.DeepEqual(r.Realms, realms) && r.More == more
		}}
	}
	update := nativeCapsMessage(t, "mds-caps-native-caps-update", ceph.ClientCapsMessage, 12, nativeCapsFlushTID)
	wantCaps, err := DecodeCaps(update, 0)
	if err != nil {
		t.Fatal(err)
	}
	vectors["caps-update"] = vector{update, func(in ClientInbound) bool {
		return in.TID == nativeCapsFlushTID && reflect.DeepEqual(*in.Caps, wantCaps)
	}}
	release := nativeCapsMessage(t, "mds-caps-native-cap-release", ceph.ClientCapReleaseMessage, 2, 0)
	items, barrier, err := DecodeCapRelease(release, 0)
	if err != nil {
		t.Fatal(err)
	}
	vectors["cap-release"] = vector{release, func(in ClientInbound) bool {
		return reflect.DeepEqual(in.CapRelease, &cephmds.CapRelease{Items: items, OSDEpochBarrier: barrier})
	}}
	leaseRelease := nativeCapsMessage(t, "mds-caps-native-lease-release", ceph.ClientLeaseMessage, 1, 0)
	wantLease, err := DecodeLease(leaseRelease, 0)
	if err != nil {
		t.Fatal(err)
	}
	vectors["lease-release"] = vector{leaseRelease, func(in ClientInbound) bool { return *in.Lease == wantLease }}

	for name, v := range vectors {
		in, known, err := DecodeClientInbound(v.m, serverTestFeatures, 0)
		if !known || err != nil || !v.check(in) {
			t.Fatalf("%s: %v %v %+v", name, known, err, in)
		}
		again := encodeInbound(t, in)
		if again.Type != v.m.Type || again.Version != v.m.Version || again.CompatVersion != v.m.CompatVersion ||
			!bytes.Equal(again.Front, v.m.Front) || !bytes.Equal(again.Middle, v.m.Middle) || !bytes.Equal(again.Data, v.m.Data) {
			t.Fatal(name, "decoded native message does not re-encode to the native bytes")
		}
	}
}

// TestEncodeClientOutboundExistingNativeVectors rebuilds each stock MDS
// message from the CLIENT-side decoders' view and requires
// EncodeClientOutbound to write the native envelope and bytes.
func TestEncodeClientOutboundExistingNativeVectors(t *testing.T) {
	natives := map[string]message.Message{}
	for name, version := range map[string]uint16{"open": 7, "reject": 7, "renewcaps": 1, "recall-state": 1, "stale": 1} {
		natives["session-"+name] = nativeSessionMessage(t, "mds-session-native-"+name, version)
	}
	for _, name := range []string{"reply-lookup", "reply-readdir", "reply-unsafe-error"} {
		natives[name] = nativeRequestMessage(t, "mds-request-native-"+name, ceph.ClientReplyMessage, 1)
	}
	natives["forward"] = nativeRequestMessage(t, "mds-request-native-forward", ceph.ClientRequestForwardMessage, 1)
	for name, tid := range map[string]uint64{"caps-grant": 0, "caps-export": 0, "caps-import": 0, "caps-flush-ack": nativeCapsFlushTID} {
		natives[name] = nativeCapsMessage(t, "mds-caps-native-"+name, ceph.ClientCapsMessage, 12, tid)
	}
	natives["lease-revoke"] = nativeCapsMessage(t, "mds-caps-native-lease-revoke", ceph.ClientLeaseMessage, 1, 0)
	natives["snap-split"] = nativeCapsMessage(t, "mds-caps-native-snap-split", ceph.ClientSnapMessage, 1, 0)
	natives["quota"] = nativeCapsMessage(t, "mds-caps-native-quota", ceph.ClientQuotaMessage, 1, 0)
	for name, native := range natives {
		o := decodeOutbound(t, native)
		if o.Session != nil {
			o.Session.Version = 0
		}
		got, err := EncodeClientOutbound(o, serverTestFeatures, 0)
		if err != nil {
			t.Fatal(name, err)
		}
		if got.Type != native.Type || got.Version != native.Version || got.CompatVersion != native.CompatVersion ||
			got.Priority != native.Priority || got.Transaction != native.Transaction ||
			!bytes.Equal(got.Front, native.Front) || !bytes.Equal(got.Middle, native.Middle) || len(got.Data) != 0 {
			t.Fatal(name, "Go encoding differs from the native message")
		}
	}
}
