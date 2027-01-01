package osd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net/netip"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func watcherBytes(version uint8, extra bool) []byte {
	item := wire.Encoder{}
	item.U8(8)
	item.U64(42)
	item.U64(^uint64(0))
	item.U32(37)
	codec.EncodeAddress(&item, ceph.Address{Type: 2, Nonce: 1000, Endpoint: netip.MustParseAddrPort("[2001:db8::1]:6800"), FlowInfo: 9, ScopeID: 3})
	if extra {
		item.U8(0xab)
	}
	entry := wire.Encoder{}
	entry.Struct(version, 1, item.Data)
	body := wire.Encoder{}
	body.U32(1)
	body.Raw(entry.Data)
	out := wire.Encoder{}
	out.Struct(1, 1, body.Data)
	return out.Data
}

func TestWatcherDecodeBoundsAndVersioning(t *testing.T) {
	data := watcherBytes(2, false)
	got, err := DecodeWatchers(data)
	if err != nil || len(got) != 1 || got[0].NameType != 8 || got[0].NameNumber != 42 || got[0].Cookie != ^uint64(0) || got[0].TimeoutSeconds != 37 || got[0].Address.FlowInfo != 9 || got[0].Address.ScopeID != 3 || got[0].Address.Endpoint != netip.MustParseAddrPort("[2001:db8::1]:6800") {
		t.Fatal(got, err)
	}
	const envelope = 1 + 1 + 4
	for i := 0; i < len(data); i++ {
		want := io.ErrUnexpectedEOF
		// The decoder also bounds each field by the entire input length.
		if i == 0 || i >= 2 && i < 4 || i >= envelope && i < len(data)-envelope {
			want = wire.ErrLimit
		}
		if got, err := DecodeWatchers(data[:i]); !errors.Is(err, want) || got != nil {
			t.Fatalf("prefix %d: got %v, %v, want %v", i, got, err, want)
		}
	}
	if _, err := DecodeWatchers(watcherBytes(1, false)); !errors.Is(err, wire.ErrVersion) {
		t.Fatal("address-less watcher", err)
	}
	for name, invalid := range map[string][]byte{"response": append(bytes.Clone(data), 0), "entry": watcherBytes(2, true)} {
		if _, err := DecodeWatchers(invalid); err == nil || !strings.Contains(err.Error(), "trailing bytes") {
			t.Fatal(name, err)
		}
	}
	if _, err := DecodeWatchers(watcherBytes(3, true)); err != nil {
		t.Fatal("newer compatible entry rejected", err)
	}
	oversized := append([]byte{}, data...)
	binary.LittleEndian.PutUint32(oversized[envelope:], ^uint32(0))
	if _, err := DecodeWatchers(oversized); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("unbounded entry allocation", err)
	}
}

func TestWatcherOperationAdmissionAndReplyBudget(t *testing.T) {
	input := Operation{Code: ceph.OSDOpListWatchers, ListWatchers: ListWatchersInput{MaxOutputBytes: 512}}
	mode, n, err := ValidateOperations([]Operation{input}, 1024)
	if err != nil || mode != FlagRead || n != 0 {
		t.Fatal(mode, n, err)
	}
	for _, tc := range []struct {
		name string
		edit func(*Operation)
		want error
	}{
		{"flags", func(o *Operation) { o.Flags = OpFailOK }, cephosd.ErrOperation},
		{"offset", func(o *Operation) { o.Offset = 1 }, ErrRequest},
		{"data", func(o *Operation) { o.Data = []byte{1} }, ErrRequest},
		{"below minimum", func(o *Operation) { o.ListWatchers.MaxOutputBytes = 9 }, ErrRequest},
		{"above limit", func(o *Operation) { o.ListWatchers.MaxOutputBytes = 1025 }, ErrRequest},
		{"snapshot", func(o *Operation) { o.Snap = 1 }, ErrRequest},
		{"omap", func(o *Operation) { o.Omap.MaxOutputBytes = 1 }, ErrRequest},
		{"xattr", func(o *Operation) { o.Xattr.Name = "x" }, ErrRequest},
		{"hint", func(o *Operation) { o.AllocHint.Flags = 1 }, ErrRequest},
		{"class", func(o *Operation) { o.Class.Class = "hello" }, ErrRequest},
		{"list snaps", func(o *Operation) { o.ListSnaps.MaxOutputBytes = 10 }, ErrRequest},
	} {
		op := input
		tc.edit(&op)
		if _, _, err := ValidateOperations([]Operation{op}, 1024); !errors.Is(err, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
	if _, _, err := ValidateOperations([]Operation{{Code: ceph.OSDOpStat}, input}, 1024); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal("compound admitted", err)
	}
	if _, _, err := ValidateOperations([]Operation{{Code: ceph.OSDOpStat, ListWatchers: input.ListWatchers}}, 1024); !errors.Is(err, ErrRequest) {
		t.Fatal("inactive input", err)
	}
	data := watcherBytes(2, false)
	reply := OperationResult{Code: ceph.OSDOpListWatchers, PayloadLength: uint32(len(data)), Data: data}
	if err := validateListWatchersReply(input, reply, outputPolicy{success: true}); err != nil {
		t.Fatal(err)
	}
	small := input
	small.ListWatchers.MaxOutputBytes = uint32(len(data) - 1)
	if err := validateListWatchersReply(small, reply, outputPolicy{success: true}); err == nil || !strings.Contains(err.Error(), "differs from request or budget") {
		t.Fatal("over-budget output", err)
	}
	if err := validateListWatchersReply(input, reply, outputPolicy{success: false}); !errors.Is(err, errFailedOutput) {
		t.Fatal("failed listing output", err)
	}
	reply = OperationResult{Code: ceph.OSDOpListWatchers}
	if err := validateListWatchersReply(input, reply, outputPolicy{success: false}); err != nil {
		t.Fatal("signed refusal rejected", err)
	}
	if err := validateListWatchersReply(input, reply, outputPolicy{success: true}); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("success without listing", err)
	}
	request := Request{MapEpoch: 11, Object: "object", Locator: cephosd.Locator{Pool: 7, Hash: -1}, Operations: []Operation{input}}
	if _, err := EncodeRequest(request, oracleFeatures, 1024); err != nil {
		t.Fatal("head listing", err)
	}
	request.ReadSnap = 3
	if _, err := EncodeRequest(request, oracleFeatures, 1024); !errors.Is(err, ErrRequest) {
		t.Fatal("listing at a snapshot", err)
	}
	request.ReadSnap = 0
	request.Operations[0].ListWatchers.MaxOutputBytes = 1000
	if _, err := EncodeRequest(request, oracleFeatures, 1024); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("combined envelope budget not enforced", err)
	}
}

func FuzzDecodeWatchers(f *testing.F) {
	f.Add(watcherBytes(2, false))
	f.Add([]byte{1, 1, 4, 0, 0, 0, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, p []byte) {
		if len(p) > 65536 {
			t.Skip()
		}
		entries, err := DecodeWatchers(p)
		const minEntry = 6 + 9 + 8 + 4 + 19
		if err != nil && entries != nil || len(entries) > len(p)/minEntry {
			t.Fatalf("%d watchers in %d bytes: %v", len(entries), len(p), err)
		}
	})
}
