package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type checksumNativeReceipt struct {
	Code           int32                `json:"code"`
	Data           []byte               `json:"data"`
	Values         []uint64             `json:"values"`
	ReadSnap       uint64               `json:"read_snap"`
	SelectedBefore *nativeXattrSnapshot `json:"selected_before,omitempty"`
	SelectedAfter  *nativeXattrSnapshot `json:"selected_after,omitempty"`
	Before         omapWriteState       `json:"before"`
	After          omapWriteState       `json:"after"`
}

func nativeChecksum(t *testing.T, ctx context.Context, object string, offset, length uint64, chunk uint32, seed uint64, algorithm uint8, snap uint64) checksumNativeReceipt {
	t.Helper()
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	fields := map[string]any{"object": object, "offset": offset, "length": length, "chunk_size": chunk, "seed": seed, "type": algorithm}
	if snap != 0 {
		fields["snap"] = snap
	}
	input, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	if err := testcluster.ControlDaemonInput(ctx, dir, "verify", "osd-checksum", "compare", testcluster.ControlInput{Name: "osd-checksum-input.json", Data: input}); err != nil {
		t.Fatal(err)
	}
	output, err := os.ReadFile(filepath.Join(dir, "osd-checksum-result.json"))
	if err != nil {
		t.Fatal(err)
	}
	var receipt checksumNativeReceipt
	if err := json.Unmarshal(output, &receipt); err != nil {
		t.Fatal(err)
	}
	return receipt
}

// TestCephOSDChecksumIntegration compares standalone head CHECKSUM for
// CRC32C, xxHash32 and xxHash64 with the independent C rados_checksum API on
// binary contents: raw output bytes, full-width values (xxHash64 seeds with
// high bits set), aggregate codes and unchanged head bytes, version and mtime.
// Cases cover zero and nonzero seeds, one value over the extent, seeded
// chunks, aligned and unaligned (-EINVAL) EOF trimming, reads at and past EOF
// with no output and a missing object (-ENOENT), whose per-op status is not
// inferred from the C aggregate error. Echoed type and chunk metadata survive
// successful and failed replies. Native librados may route and retry its
// reads; that behaviour is not part of the Go transport. Pinned sources:
// src/osd/PrimaryLogPG.cc (do_checksum) and src/common/Checksummer.h at
// v20.2.4. Not verified: EC pools, scoped read-only credentials and mutation
// races.
//
//scenario:covers CLIENT to OSD
func TestCephOSDChecksumIntegration(t *testing.T) {
	c, _, base, _ := osdFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	baseline := []byte{0, 255, 'c', 'r', 'c', '3', '2', 'c', 0, 128, 'x', 'y'}
	prepared := false
	t.Cleanup(func() {
		if prepared {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			if !nativeOmapWrite(t, cleanup, base, "cleanup", omapWriteInput{}).Cleanup.Removed {
				t.Error("checksum fixture cleanup failed")
			}
		}
	})
	owned := nativeOmapWrite(t, ctx, base, "prepare", omapWriteInput{Seed: &omapWriteSeed{Baseline: baseline}, Reserve: 1})
	prepared = true
	if len(owned.Objects) != 2 {
		t.Fatal("checksum fixture ownership missing")
	}
	main, absent := owned.Objects[0], owned.Objects[1]
	connections := map[int32]*osd.Connection{}
	defer func() {
		for _, conn := range connections {
			_ = conn.Close()
		}
	}()
	type caseReceipt struct {
		Name   string                `json:"name"`
		Type   uint8                 `json:"type"`
		Seed   uint64                `json:"seed"`
		Native checksumNativeReceipt `json:"native"`
		Go     osd.Reply             `json:"go"`
	}
	var evidence []caseReceipt
	defer func() {
		data, err := json.Marshal(evidence)
		if err == nil && len(data) <= 512<<10 {
			err = testcluster.WritePublicEvidence(filepath.Join(os.Getenv("CEPH_MSGR_CONTROL_DIR"), "osd-checksum-results.json"), data)
		}
		if err != nil {
			t.Error(err)
		}
	}()
	for _, algorithm := range []struct {
		name string
		kind uint8
	}{{"CRC32C", cephosd.ChecksumCRC32C}, {"XXHASH32", cephosd.ChecksumXXHash32}, {"XXHASH64", cephosd.ChecksumXXHash64}} {
		for _, tc := range []struct {
			name, object   string
			offset, length uint64
			chunk          uint32
			seed           uint64
			code           int32
		}{
			{"single seeded checksum", main, 0, 12, 0, 0xffffffff, 0},
			{"single zero seed", main, 0, 12, 0, 0, 0},
			{"chunked binary extent", main, 2, 8, 4, 0x12345678, 0},
			{"trimmed aligned extent", main, 8, 8, 4, 0, 0},
			{"trimmed unaligned signed EINVAL", main, 6, 8, 4, 0xffffffff, -22},
			{"exact EOF empty output", main, 12, 8, 4, 0xffffffff, 0},
			{"past EOF empty output", main, 20, 8, 4, 0xffffffff, 0},
			{"absent signed ENOENT", absent, 0, 8, 4, 0xffffffff, -2},
		} {
			t.Run(algorithm.name+"/"+tc.name, func(t *testing.T) {
				seed := tc.seed
				if algorithm.kind == cephosd.ChecksumXXHash64 && seed != 0 {
					seed |= 0xfedcba9800000000 // Exercise bits that a uint32 projection would lose.
				}
				native := nativeChecksum(t, ctx, tc.object, tc.offset, tc.length, tc.chunk, seed, algorithm.kind, 0)
				if native.Code != tc.code || !reflect.DeepEqual(native.Before, native.After) {
					t.Fatal("native checksum result/state", native)
				}
				selected := nativeMutation(t, ctx, map[string]any{"compare": false, "placement": true, "object": tc.object, "namespace": ""}).Placement
				if connections[selected.ID] == nil {
					connections[selected.ID] = mutationConnection(t, c, ctx, selected)
				}
				op := osd.Operation{Code: osd.Checksum, Offset: tc.offset, Length: tc.length, Checksum: cephosd.ChecksumInput{Type: algorithm.kind, ChunkSize: tc.chunk, Seed: seed}}
				reply, err := connections[selected.ID].Request(ctx, osdObjectRequest(selected, op))
				if tc.code < 0 {
					var server *osd.Error
					if !errors.As(err, &server) || server.Code != tc.code {
						t.Fatal("checksum signed error", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
				// The C convenience API exposes only the aggregate result. An early
				// missing-object reply has aggregate -ENOENT with per-op result zero.
				// Keep raw per-op metadata without inventing a C per-op observation.
				if reply.Code != native.Code || len(reply.Operations) != 1 || tc.code >= 0 && reply.Operations[0].Result != 0 || !bytes.Equal(reply.Operations[0].Data, native.Data) || !reflect.DeepEqual(reply.Operations[0].Checksum.Values, native.Values) && (len(native.Values) != 0 || len(reply.Operations[0].Checksum.Values) != 0) {
					t.Fatal("Go checksum differs from independent librados", reply, native)
				}
				if reply.Operations[0].Checksum.Type != algorithm.kind || reply.Operations[0].Checksum.ChunkSize != tc.chunk {
					t.Fatal("checksum echoed union lost", reply.Operations[0])
				}
				after := nativeOmapWrite(t, ctx, base, "observe", omapWriteInput{Object: tc.object}).State
				if after.Code != native.After.Code || after.Version != native.After.Version || after.Seconds != native.After.Seconds || after.Nanos != native.After.Nanos || !bytes.Equal(after.Data, native.After.Data) {
					t.Fatal("checksum changed bytes/version/mtime", after, native.After)
				}
				evidence = append(evidence, caseReceipt{tc.name, algorithm.kind, seed, native, reply})
			})
			if t.Failed() {
				return
			}
		}
	}

}

// TestCephOSDChecksumWholeObjectIntegration compares whole-object CHECKSUM
// with the C rados_checksum API given a zero offset and length: result code,
// raw output and values for each algorithm. An object with data returns one
// digest, equal to that of its full extent, and its size as the length. An
// empty object returns a zero count and length zero, a missing one -ENOENT.
// The stock OSD answers -EINVAL to a chunk size without a length, and the
// client refuses that request before submission.
//
//scenario:covers CLIENT to OSD
func TestCephOSDChecksumWholeObjectIntegration(t *testing.T) {
	c, _, base, _ := osdFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	baseline := []byte("whole\x00\xff\x80object bytes")
	prepared := false
	t.Cleanup(func() {
		if prepared {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			if !nativeOmapWrite(t, cleanup, base, "cleanup", omapWriteInput{}).Cleanup.Removed {
				t.Error("checksum fixture cleanup failed")
			}
		}
	})
	owned := nativeOmapWrite(t, ctx, base, "prepare", omapWriteInput{Seed: &omapWriteSeed{Baseline: baseline}, Reserve: 2})
	prepared = true
	if len(owned.Objects) != 3 {
		t.Fatal("checksum fixture ownership missing")
	}
	full, empty, missing := owned.Objects[0], owned.Objects[1], owned.Objects[2]
	send := func(object string, op osd.Operation) (osd.Reply, error) {
		route := nativeMutation(t, ctx, map[string]any{"compare": false, "placement": true, "object": object, "namespace": ""}).Placement
		o := mutationConnection(t, c, ctx, route)
		defer func() { _ = o.Close() }()
		r := osdObjectRequest(route, op)
		if op.Code == osd.Create {
			r.ModificationTime = osd.Time{Seconds: 1760200400}
		}
		return o.Request(ctx, r)
	}
	if _, err := send(empty, osd.Operation{Code: osd.Create, Flags: osd.ExclusiveCreate}); err != nil {
		t.Fatal("create the empty object", err)
	}
	for _, algorithm := range []struct {
		name string
		kind uint8
		seed uint64
	}{{"CRC32C", cephosd.ChecksumCRC32C, 0xffffffff}, {"XXHASH32", cephosd.ChecksumXXHash32, 0x12345678}, {"XXHASH64", cephosd.ChecksumXXHash64, 0xfedcba9812345678}} {
		input := cephosd.ChecksumInput{Type: algorithm.kind, Seed: algorithm.seed, WholeObject: true}
		for _, tc := range []struct {
			name, object string
			code         int32
			data         []byte
			digests      int
		}{
			{"object with data", full, 0, baseline, 1},
			{"empty object", empty, 0, nil, 0},
			{"missing object", missing, -2, nil, 0},
		} {
			t.Run(algorithm.name+"/"+tc.name, func(t *testing.T) {
				native := nativeChecksum(t, ctx, tc.object, 0, 0, 0, algorithm.seed, algorithm.kind, 0)
				if native.Code != tc.code || native.Before.Code != int(tc.code) || !bytes.Equal(native.Before.Data, tc.data) || len(native.Values) != tc.digests {
					t.Fatal("native whole-object checksum or object state", native)
				}
				reply, err := send(tc.object, osd.Operation{Code: osd.Checksum, Checksum: input})
				if tc.code < 0 {
					var server *osd.Error
					if !errors.As(err, &server) || server.Code != tc.code {
						t.Fatal("missing object error", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
				if reply.Code != native.Code || len(reply.Operations) != 1 {
					t.Fatal("result differs from librados", reply, native)
				}
				op := reply.Operations[0]
				t.Logf("length %d, raw %x, librados raw %x", op.Length, op.Data, native.Data)
				if op.Length != uint64(len(tc.data)) || !bytes.Equal(op.Data, native.Data) || !slices.Equal(op.Checksum.Values, native.Values) {
					t.Fatal("whole-object checksum differs from librados", op, native)
				}
				if tc.code == 0 && len(op.Data) == 0 {
					t.Fatal("whole-object checksum lacks its value count")
				}
				if tc.digests == 1 {
					extent := nativeChecksum(t, ctx, tc.object, 0, uint64(len(tc.data)), 0, algorithm.seed, algorithm.kind, 0)
					if !slices.Equal(extent.Values, op.Checksum.Values) {
						t.Fatal("whole-object checksum differs from that of its extent", op, extent)
					}
				}
			})
		}
		t.Run(algorithm.name+"/chunk size", func(t *testing.T) {
			if native := nativeChecksum(t, ctx, full, 0, 0, 4, algorithm.seed, algorithm.kind, 0); native.Code != -22 {
				t.Fatal("stock OSD accepted a chunk size without a length", native)
			}
			chunked := input
			chunked.ChunkSize = 4
			reply, err := send(full, osd.Operation{Code: osd.Checksum, Checksum: chunked})
			var server *osd.Error
			if err == nil || errors.As(err, &server) || reply.Submission.Transaction != 0 {
				t.Fatal("chunked whole-object checksum was submitted", reply, err)
			}
		})
	}
}
