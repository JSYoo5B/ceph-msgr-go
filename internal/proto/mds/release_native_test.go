package mds

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The producer and SDK hashes are checked by tools/native_vectors.py check.
// Bind every supplied segment to its receipt before comparing wire values.
func TestReleaseNativeSegments(t *testing.T) {
	for _, suite := range []struct {
		family, kind string
		count        int
	}{
		{"quincy", "map", 5}, {"quincy", "session", 8}, {"quincy", "request", 8}, {"quincy", "caps", len(readNativeCapsProof(t).Fixtures)},
		{"reef", "map", 5}, {"reef", "request", 8}, {"umbrella", "request", 8}, {"umbrella", "caps", len(readNativeCapsProof(t).Fixtures)},
	} {
		t.Run(suite.family+"/"+suite.kind, func(t *testing.T) {
			dir := suite.family + "/"
			data, err := os.ReadFile("testdata/" + dir + "mds-" + suite.kind + "-native-provenance.json")
			if err != nil {
				t.Fatal(err)
			}
			var proof struct {
				Family     string                    `json:"ceph_release"`
				Terminated bool                      `json:"builder_termination_completed"`
				Canonical  bool                      `json:"canonical_message_encode_verified"`
				Decoded    bool                      `json:"native_payload_decoder_verified"`
				Fixtures   map[string]map[string]any `json:"fixtures"`
			}
			if err := json.Unmarshal(data, &proof); err != nil || proof.Family != suite.family || !proof.Canonical || !proof.Decoded || !proof.Terminated || len(proof.Fixtures) != suite.count {
				t.Fatal("native release proof", err)
			}
			segments := []string{"header", "front", "data"}
			if suite.kind == "caps" {
				segments = append(segments, "middle")
			}
			for name, record := range proof.Fixtures {
				for _, segment := range segments {
					raw := nativeMapBytes(t, dir+name, segment)
					if record[segment+"_sha256"] != fmt.Sprintf("%x", sha256.Sum256(raw)) || record[segment+"_bytes"] != float64(len(raw)) {
						t.Fatalf("native segment differs: %s %s", name, segment)
					}
				}
			}
		})
	}
}

func TestReefNativeMDSMap(t *testing.T) {
	m := nativeMapMessage(t, "reef/mds-map-native-mdsmap-populated")
	got, err := DecodeMDSMapMessage(m, wire.DefaultLimit)
	if err != nil || got.Epoch != 23 || got.Map.Name != "native-fs" || len(got.Map.Daemons) != 2 || got.Map.QuiesceLeader != 0 || len(got.Map.QuiesceMembers) != 0 {
		t.Fatalf("Reef MDSMap: %+v %v", got.Map, err)
	}
}

func TestReleaseNativeInodes(t *testing.T) {
	for family, version := range map[string]byte{"reef/": 7, "": 8, "umbrella/": 9} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			m := nativeRequestMessage(t, family+"mds-request-native-reply-lookup", ceph.ClientReplyMessage, 1)
			r, err := DecodeClientReply(m, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			realms, err := DecodeSnapTrace(r.Snap)
			if err != nil || len(realms) != 2 {
				t.Fatal("native snap trace", err)
			}
			for _, realm := range realms {
				if (realm.Flags != nil) != (version == 9) || version == 9 && *realm.Flags != 4 {
					t.Fatalf("v%d snapshot flags: %v", version, realm.Flags)
				}
			}
			trace, err := DecodeTrace(r.Trace, TraceShape{Dentry: true, Target: true})
			if err != nil || trace.Target == nil || trace.DirInode == nil {
				t.Fatal("lookup trace", err)
			}
			for _, inode := range []*cephmds.InodeStat{trace.DirInode, trace.Target} {
				if (inode.OptionalMetadata == nil) != (version == 7) || (inode.SubvolumeID != nil) != (version == 9) || version == 9 && *inode.SubvolumeID != 0x1122334455667788 {
					t.Fatalf("v%d optional inode fields: %+v", version, inode)
				}
				b, err := EncodeInodeStat(*inode)
				if err != nil || len(b) == 0 || b[0] != version || inode == trace.DirInode && !bytes.HasPrefix(r.Trace, b) || inode == trace.Target && !bytes.HasSuffix(r.Trace, b) {
					t.Fatalf("v%d inode %d differs from native trace: %v", version, inode.Ino, err)
				}
			}
		})
	}
}

func TestUmbrellaNativeCaps(t *testing.T) {
	for _, kind := range []string{"grant", "export", "import", "flush-ack", "update"} {
		name := "mds-caps-native-caps-" + kind
		var tid uint64
		if kind == "flush-ack" || kind == "update" {
			tid = nativeCapsFlushTID
		}
		m := nativeCapsMessage(t, "umbrella/"+name, ceph.ClientCapsMessage, 13, tid)
		got, err := DecodeCaps(m, wire.DefaultLimit)
		if err != nil || got.SubvolumeID == nil || *got.SubvolumeID != 0x1122334455667788 {
			t.Fatalf("%s: subvolume %v %v", kind, got.SubvolumeID, err)
		}
		checkNativeEnvelope(t, "umbrella/"+name, EncodeCaps(got, tid), m)
		if len(got.SnapTrace) != 0 {
			realms, err := DecodeSnapTrace(got.SnapTrace)
			if err != nil || len(realms) == 0 || realms[0].Flags == nil || *realms[0].Flags != 4 {
				t.Fatalf("%s: snapshot flags %v %v", kind, realms, err)
			}
		}
		// The independently generated Tentacle trace carries v1 realms.
		old, err := DecodeCaps(nativeCapsMessage(t, name, ceph.ClientCapsMessage, 12, tid), wire.DefaultLimit)
		if err != nil {
			t.Fatal(err)
		}
		got.SnapTrace = old.SnapTrace
		got.SubvolumeID = nil
		checkNativeEnvelope(t, name, EncodeCaps(got, tid), nativeCapsMessage(t, name, ceph.ClientCapsMessage, 12, tid))
	}
}
