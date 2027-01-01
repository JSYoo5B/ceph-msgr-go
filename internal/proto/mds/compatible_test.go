package mds

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestMDSMapExtensionBoundaries(t *testing.T) {
	full, offsets := testMDSMap()
	shape := func(ev byte, blob []byte) []byte {
		b := bytes.Clone(blob)
		b[offsets["extension"]] = ev
		binary.LittleEndian.PutUint32(b[2:], uint32(len(b)-6))
		return b
	}
	// v18.2.2 MDSMap::encode writes bal_rank_mask last.
	reef := full[:offsets["max_xattr"]]
	m, err := DecodeMDSMap(shape(17, reef), 0)
	if err != nil || m.BalanceRankMask != "0-2" || m.MaxXattrSize != 0 || m.QuiesceLeader != 0 {
		t.Fatal(m, err)
	}
	want, err := DecodeMDSMap(full, 0)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeMDSMap(shape(20, append(bytes.Clone(full), 1)), 0)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal(got, err)
	}
	for name, b := range map[string][]byte{"short17": shape(17, reef[:len(reef)-1]), "extra17": shape(17, full), "short20": shape(20, full[:len(full)-1])} {
		if _, err := DecodeMDSMap(b, 0); err == nil {
			t.Error(name)
		}
	}
}

func TestKnownCephFSMessageCompat(t *testing.T) {
	id := uint64(123)
	caps := EncodeCaps(cephmds.Caps{Op: cephmds.CapOpUpdate, SubvolumeID: &id}, 17)
	caps.CompatVersion = 5
	if _, err := DecodeCaps(caps, 0); err != nil {
		t.Fatal("caps 13/5", err)
	}
	session := message.Message{Type: ceph.ClientSessionMessage, Version: 7, CompatVersion: 3, Front: serverOpen(t)}
	if _, err := DecodeClientSession(session, 0); err != nil {
		t.Fatal("session 7/3", err)
	}
}

func TestCephFSMessageExtensions(t *testing.T) {
	id := uint64(123)
	c := cephmds.Caps{Op: cephmds.CapOpUpdate, SubvolumeID: &id}
	caps := EncodeCaps(c, 17)
	open := message.Message{Type: ceph.ClientSessionMessage, Version: 7, CompatVersion: 1, Front: serverOpen(t)}
	want, err := DecodeClientSession(open, 0)
	if err != nil {
		t.Fatal(err)
	}
	want.Version++
	blob, _ := testMDSMap()
	for _, tc := range []struct {
		name   string
		m      message.Message
		decode func(message.Message) error
	}{
		{"caps", caps, func(m message.Message) error {
			got, err := DecodeCaps(m, 0)
			if err == nil && !reflect.DeepEqual(got, c) {
				t.Error(got)
			}
			return err
		}},
		{"session", open, func(m message.Message) error {
			got, err := DecodeClientSession(m, 0)
			if err == nil && !reflect.DeepEqual(got, want) {
				t.Error(got)
			}
			return err
		}},
		{"map", testMDSMessage(blob), func(m message.Message) error {
			got, err := DecodeMDSMapMessage(m, 0)
			if err == nil && !bytes.Equal(got.RawMap, blob) {
				t.Error("map changed")
			}
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := tc.m
			m.Version++
			m.Front = append(bytes.Clone(m.Front), 1, 0, 0, 0)
			if err := tc.decode(m); err != nil {
				t.Fatal(err)
			}
			m.CompatVersion = m.Version
			if err := tc.decode(m); !errors.Is(err, wire.ErrVersion) {
				t.Fatal("compat", err)
			}
			m.CompatVersion = 1
			m.Front = tc.m.Front[:len(tc.m.Front)-1]
			if err := tc.decode(m); err == nil || errors.Is(err, wire.ErrVersion) {
				t.Fatal("short prefix", err)
			}
		})
	}
}

func TestCephFSStructureExtensions(t *testing.T) {
	id := uint64(42)
	inode, err := EncodeInodeStat(cephmds.InodeStat{SubvolumeID: &id, OptionalMetadata: make([]byte, 4)})
	if err != nil {
		t.Fatal(err)
	}
	blob, _ := testMDSMap()
	envelope := func(v uint8, size int) []byte { var e wire.Encoder; e.Struct(v, 1, make([]byte, size)); return e.Data }
	for _, tc := range []struct {
		name   string
		raw    []byte
		decode func([]byte) (any, error)
	}{
		{"inode", inode, func(b []byte) (any, error) { return DecodeTrace(b, TraceShape{Target: true}) }},
		{"realm", envelope(2, 68), func(b []byte) (any, error) { return DecodeSnapTrace(b) }},
		{"lease", envelope(2, 14), func(b []byte) (any, error) { d := wire.NewDecoderLimit(b, 1024); return decodeLeaseStat(d), d.Done() }},
		{"dir", envelope(1, 12), func(b []byte) (any, error) { d := wire.NewDecoderLimit(b, 1024); return decodeDirStat(d), d.Done() }},
		{"create", envelope(1, 12), func(b []byte) (any, error) { return DecodeCreateExtra(b) }},
		{"mdsmap", blob, func(b []byte) (any, error) { return DecodeMDSMap(b, 0) }},
		{"fsmap", testFullMap().Front[4:], func(b []byte) (any, error) {
			m := testFullMap()
			m.Front = append(m.Front[:4], b...)
			got, err := DecodeFSMap(m, 0)
			return got.Filesystems, err
		}},
		{"fsmapuser", testFSMap().Front[4:], func(b []byte) (any, error) {
			m := testFSMap()
			m.Front = append(m.Front[:4], b...)
			got, err := DecodeFSMapUser(m, 0)
			return got.Filesystems, err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := tc.decode(tc.raw)
			if err != nil {
				t.Fatal(err)
			}
			check := func(compat uint8, p []byte) (any, error) {
				var e wire.Encoder
				e.Struct(tc.raw[0]+1, compat, p)
				return tc.decode(e.Data)
			}
			prefix := tc.raw[6:]
			got, err := check(tc.raw[1], append(bytes.Clone(prefix), 0x55))
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatal(got, err)
			}
			if _, err := check(tc.raw[0]+1, prefix); !errors.Is(err, wire.ErrVersion) {
				t.Fatal("compat", err)
			}
			if _, err := check(tc.raw[1], prefix[:len(prefix)-1]); err == nil || errors.Is(err, wire.ErrVersion) {
				t.Fatal("short prefix", err)
			}
		})
	}
}

func TestPeerMapAdmissionStaysExact(t *testing.T) {
	blob, offsets := testMDSMap()
	original := testMDSMessage(blob)
	if _, err := DecodePeerMDSMapMessage(original, 0); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"header", "map", "extension"} {
		t.Run(field, func(t *testing.T) {
			raw := bytes.Clone(blob)
			if field == "map" {
				raw[0]++
			}
			if field == "extension" {
				raw[offsets["extension"]] = 20
			}
			m := testMDSMessage(raw)
			if field == "header" {
				m.Version++
			}
			if _, err := DecodeMDSMapMessage(m, 0); err != nil {
				t.Fatal(err)
			}
			if _, err := DecodePeerMDSMapMessage(m, 0); !errors.Is(err, wire.ErrVersion) {
				t.Fatal("peer accepted extension", err)
			}
			if field != "header" {
				if _, err := EncodeMDSMapMessage(ceph.FSID{}, raw, "", 0); !errors.Is(err, cephmds.ErrPeerMessageContent) {
					t.Fatal("sent peer extension", err)
				}
			}
		})
	}
}
