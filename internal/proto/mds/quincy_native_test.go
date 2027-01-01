package mds

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The vectors under testdata/quincy come from the MDS encoders of tools/, built
// from the pinned v17.2.8 source. TestReleaseNativeSegments binds the bytes to
// their receipts. Each test here compares the Go decoder with what the native
// decoder of v17.2.8 reported for the same bytes.

func readQuincyProof(t *testing.T, kind string, proof any) {
	t.Helper()
	data, err := os.ReadFile("testdata/quincy/mds-" + kind + "-native-provenance.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, proof); err != nil {
		t.Fatal(err)
	}
}

func TestQuincyNativeMDSMap(t *testing.T) {
	for name, epoch := range map[string]uint32{"empty": 0, "populated": 23, "unknown": 24} {
		m := nativeMapMessage(t, "quincy/mds-map-native-mdsmap-"+name)
		got, err := DecodeMDSMapMessage(m, wire.DefaultLimit)
		if err != nil || got.Epoch != epoch {
			t.Fatal(name, got.Epoch, err)
		}
		reef, err := DecodeMDSMapMessage(nativeMapMessage(t, "reef/mds-map-native-mdsmap-"+name), wire.DefaultLimit)
		if err != nil {
			t.Fatal(err)
		}
		if name != "empty" && (reef.Map.BalanceRankMask != "0-2" || reef.Map.MaxXattrSize != 131072) {
			t.Fatal("the Reef vector lacks the two fields", name)
		}
		// Both releases encoded the same inputs. The default compat set of an
		// MDSMap grew between them.
		if name != "empty" && (len(got.Map.Compat.Incompatible.Names) == 0 || len(got.Map.Daemons) != 2) {
			t.Fatal("Quincy map lost its compat set or daemons", got.Map)
		}
		want := reef.Map
		want.BalanceRankMask, want.MaxXattrSize = "", 0
		want.Compat = quincyMapCompat(name == "empty")
		for i := range want.Daemons {
			want.Daemons[i].Compat = want.Compat
		}

		if got.Map.MaxXattrSize != 0 || !reflect.DeepEqual(got.Map, want) {
			t.Fatalf("%s\n got %+v\nwant %+v", name, got.Map, want)
		}
	}
}

// These masks and ordered pairs are the fields of the stored v17.2.8
// map and mds_info_t records, including the unrecognized feature.
func quincyMapCompat(empty bool) cephmds.CompatSet {
	if empty {
		set := cephmds.FeatureSet{Names: []cephmds.NamedFeature{}}
		return cephmds.CompatSet{Compatible: set, ReadOnlyCompatible: set, Incompatible: set}
	}
	return cephmds.CompatSet{
		Compatible:         cephmds.FeatureSet{Mask: 1 << 59, Names: []cephmds.NamedFeature{{ID: 59, Name: "compat-sample"}}},
		ReadOnlyCompatible: cephmds.FeatureSet{Mask: 1 << 60, Names: []cephmds.NamedFeature{{ID: 60, Name: "readonly-sample"}}},
		Incompatible: cephmds.FeatureSet{Mask: 1<<62 | 0x77e, Names: []cephmds.NamedFeature{
			{ID: 1, Name: "base v0.20"}, {ID: 2, Name: "client writeable ranges"},
			{ID: 3, Name: "default file layouts on dirs"}, {ID: 4, Name: "dir inode in separate object"},
			{ID: 5, Name: "mds uses versioned encoding"}, {ID: 6, Name: "dirfrag is stored in omap"},
			{ID: 8, Name: "no anchor table"}, {ID: 9, Name: "file layout v2"},
			{ID: 10, Name: "snaprealm v2"}, {ID: 62, Name: "opaque-wire-feature"},
		}},
	}
}

func TestQuincyNativeSessions(t *testing.T) {
	var proof nativeSessionProof
	readQuincyProof(t, "session", &proof)
	extended := 0
	for name, fixture := range proof.Fixtures {
		r := fixture.Decoded
		got, err := DecodeClientSession(nativeSessionMessage(t, "quincy/"+name, r.Version), wire.DefaultLimit)
		if err != nil {
			t.Fatal(name, err)
		}
		want := cephmds.ClientSession{Version: r.Version, Op: r.Op, Sequence: r.Sequence, MaxCaps: r.MaxCaps, MaxLeases: r.MaxLeases, OldestClientTID: NoOldestClientTID}
		if r.Version == 5 {
			extended++
			want.Flags, want.Metadata = r.Flags, r.Metadata
			features, flags := nativeBitsetImage(got.SupportedFeatures), nativeBitsetImage(got.MetricFlags)
			var metric wire.Encoder
			metric.Struct(1, 1, flags)
			if hex.EncodeToString(features) != r.SupportedFeatures || hex.EncodeToString(metric.Data) != r.MetricSpec {
				t.Fatalf("%s: bitsets %x / %x, native %s / %s", name, features, metric.Data, r.SupportedFeatures, r.MetricSpec)
			}
			want.SupportedFeatures, want.MetricFlags = got.SupportedFeatures, got.MetricFlags
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s\n got %+v\nwant %+v", name, got, want)
		}
	}
	if open := proof.Fixtures["mds-session-native-open"].Decoded; extended != 3 || open.SupportedFeatures != "08000000ffff1f0000000000" {
		t.Fatal("version 5 vectors", extended, open.SupportedFeatures)
	}
}

func checkQuincyInode(t *testing.T, what string, got *cephmds.InodeStat, r *nativeInodeReceipt) {
	t.Helper()
	if got == nil || r == nil {
		t.Fatal(what, "is missing", got != nil, r != nil)
	}
	want := inodeFromReceipt(t, r)
	want.OptionalMetadata = nil
	if !reflect.DeepEqual(*got, want) || got.FscryptAuth != nil || got.FscryptFile != nil {
		t.Fatalf("%s\n got %+v\nnative %+v", what, *got, want)
	}
}

func TestQuincyNativeInodes(t *testing.T) {
	var proof nativeRequestProof
	readQuincyProof(t, "request", &proof)
	decode := func(name string) (cephmds.ClientReply, *nativeReplyReceipt, cephmds.Trace) {
		m := nativeRequestMessage(t, "quincy/"+name, ceph.ClientReplyMessage, 1)
		reply, err := DecodeClientReply(m, wire.DefaultLimit)
		if err != nil {
			t.Fatal(name, err)
		}
		trace, err := DecodeTrace(reply.Trace, TraceShape{Dentry: reply.IsDentry, Target: reply.IsTarget})
		if err != nil {
			t.Fatal(name, err)
		}
		return reply, proof.Fixtures[name].Reply, trace
	}
	reply, r, trace := decode("mds-request-native-reply-lookup")
	checkQuincyInode(t, "directory", trace.DirInode, r.Trace.DirInode)
	checkQuincyInode(t, "target", trace.Target, r.Trace.Target)
	if trace.DirInode.Fscrypt || !trace.Target.Fscrypt {
		t.Fatal("fscrypt flags", trace.DirInode.Fscrypt, trace.Target.Fscrypt)
	}
	if reply.Trace[0] != 6 {
		t.Fatal("inode version", reply.Trace[0])
	}
	reply, r, trace = decode("mds-request-native-reply-readdir")
	checkQuincyInode(t, "listed directory", trace.Target, r.Trace.Target)
	listing, err := DecodeReaddir(reply.Extra)
	if err != nil || len(listing.Entries) != 2 || len(r.Readdir.Entries) != 2 {
		t.Fatal("readdir", len(listing.Entries), err)
	}
	for i := range listing.Entries {
		checkQuincyInode(t, listing.Entries[i].Name, &listing.Entries[i].Inode, &r.Readdir.Entries[i].Inode)
	}
}

// The client sends one layout to every release. Quincy reads its beginning and
// skips the empty fscrypt fields at the end.
const quincyFscryptTail = "\x00\x00\x00\x00\x00\x00\x00\x00"

func TestQuincyNativeRequestsAreAPrefix(t *testing.T) {
	var proof nativeRequestProof
	readQuincyProof(t, "request", &proof)
	count := 0
	for name, fixture := range proof.Fixtures {
		if fixture.Request == nil {
			continue
		}
		count++
		native := nativeRequestMessage(t, "quincy/"+name, ceph.ClientRequestMessage, 5)
		m, err := EncodeClientRequest(requestFromReceipt(t, fixture.Request), allMDSFeatures)
		if err != nil || m.Version != 6 || m.CompatVersion != 1 || !bytes.Equal(m.Front, append(bytes.Clone(native.Front), quincyFscryptTail...)) {
			t.Fatalf("%s: %v\n got %x\nnative %x", name, err, m.Front, native.Front)
		}
	}
	if count != 4 {
		t.Fatal("request vectors", count)
	}
}

func TestQuincyNativeCaps(t *testing.T) {
	var proof nativeCapsProof
	readQuincyProof(t, "caps", &proof)
	for _, kind := range []string{"grant", "export", "import", "flush-ack", "update"} {
		name := "mds-caps-native-caps-" + kind
		var tid uint64
		if kind == "flush-ack" || kind == "update" {
			tid = nativeCapsFlushTID
		}
		native := nativeCapsMessage(t, "quincy/"+name, ceph.ClientCapsMessage, 11, tid)
		got, err := DecodeCaps(native, wire.DefaultLimit)
		if err != nil {
			t.Fatal(kind, err)
		}
		var r nativeCapsReceipt
		strictNativeReceipt(t, name, proof.Fixtures[name].Caps, &r)
		if want := capsFromReceipt(t, &r); r.Version != 11 || !reflect.DeepEqual(got, want) || got.FscryptAuth != nil || got.FscryptFile != nil {
			t.Fatalf("%s\n got %+v\nnative %+v", kind, got, want)
		}
		checkNativeCapsBlobs(t, got, &r)
		// See TestQuincyNativeRequestsAreAPrefix.
		want := message.Message{Version: 12, Front: append(bytes.Clone(native.Front), quincyFscryptTail...), Middle: native.Middle}
		if m := EncodeCaps(got, tid); m.Version != want.Version || !bytes.Equal(m.Front, want.Front) || !bytes.Equal(m.Middle, want.Middle) {
			t.Fatalf("%s\n got %x\nwant %x", kind, m.Front, want.Front)
		}
	}
}
