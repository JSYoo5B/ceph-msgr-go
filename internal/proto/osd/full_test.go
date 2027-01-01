package osd

import (
	"encoding/binary"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"testing"
)

func TestFullFlagsEncodeV6V8AndRefuseMisuse(t *testing.T) {
	flagsOf := func(version int, r RoutedRequest) (uint32, error) {
		if version == 6 {
			m, err := EncodeRequest(r.Request, oracleFeatures, 1024)
			if err != nil {
				return 0, err
			}
			return binary.LittleEndian.Uint32(m.Front[8:]), nil
		}
		m, err := EncodeRequestV8(r, v8OracleFeatures, 1024)
		if err != nil {
			return 0, err
		}
		return binary.LittleEndian.Uint32(m.Front[32:]), nil
	}
	for _, version := range []int{6, 8} {
		base := nativeV8Request("mutation")
		plain, err := flagsOf(version, base)
		if err != nil {
			t.Fatal(err)
		}
		try, force := base, base
		try.FullTry, force.FullForce = true, true
		gotTry, err1 := flagsOf(version, try)
		gotForce, err2 := flagsOf(version, force)
		if err1 != nil || err2 != nil || gotTry != plain|uint32(FlagFullTry) || gotForce != plain|uint32(FlagFullForce) {
			t.Fatal("full flags not encoded", version, plain, gotTry, gotForce, err1, err2)
		}
		both := base
		both.FullTry, both.FullForce = true, true
		read := nativeV8Request("read")
		read.FullTry = true
		for name, r := range map[string]RoutedRequest{"both": both, "read vector": read} {
			if _, err := flagsOf(version, r); !errors.Is(err, ErrRequest) {
				t.Fatal("misuse accepted", name, version, err)
			}
		}
	}
}

func TestReplicaReadFlagsEncodeAndRefuseUnsafeVectors(t *testing.T) {
	flagsOf := func(version int, r RoutedRequest) (uint32, error) {
		if version == 6 {
			m, err := EncodeRequest(r.Request, oracleFeatures, 1024)
			if err != nil {
				return 0, err
			}
			return binary.LittleEndian.Uint32(m.Front[8:]), nil
		}
		m, err := EncodeRequestV8(r, v8OracleFeatures, 1024)
		if err != nil {
			return 0, err
		}
		return binary.LittleEndian.Uint32(m.Front[32:]), nil
	}
	for _, version := range []int{6, 8} {
		read := nativeV8Request("read")
		plain, err := flagsOf(version, read)
		if err != nil {
			t.Fatal(err)
		}
		for name, edit := range map[string]func(*RoutedRequest){
			"balance":  func(r *RoutedRequest) { r.BalanceReads = true },
			"localize": func(r *RoutedRequest) { r.LocalizeReads = true },
			"both":     func(r *RoutedRequest) { r.BalanceReads, r.LocalizeReads = true, true },
		} {
			r := read
			edit(&r)
			got, err := flagsOf(version, r)
			want := plain
			if r.BalanceReads {
				want |= uint32(FlagBalanceReads)
			}
			if r.LocalizeReads {
				want |= uint32(FlagLocalizeReads)
			}
			if err != nil || got != want {
				t.Fatal("replica flags not encoded", name, version, plain, got, err)
			}
		}
		for name, ops := range map[string][]Operation{
			"write":   {{Code: ceph.OSDOpWrite, Length: 1, Data: []byte{1}}},
			"call":    {{Code: ceph.OSDOpCall, Class: ClassInput{Class: "hello", Method: "say_hello", Mode: ClassRead, MaxOutputBytes: 8}}},
			"snaps":   {{Code: ceph.OSDOpListSnaps, ListSnaps: ListSnapsInput{MaxOutputBytes: 8}}},
			"watcher": {{Code: ceph.OSDOpListWatchers, ListWatchers: ListWatchersInput{MaxOutputBytes: 8}}},
		} {
			r := nativeV8Request("mutation")
			r.Operations, r.BalanceReads = ops, true
			if name != "write" {
				r.MTimeSeconds, r.MTimeNanoseconds = 0, 0
			}
			if _, err := flagsOf(version, r); !errors.Is(err, ErrRequest) && !errors.Is(err, cephosd.ErrOperation) {
				t.Fatal("unsafe replica-read vector accepted", name, version, err)
			}
		}
	}
}

func TestRetryAttemptSetsRetryFlagAndIsBounded(t *testing.T) {
	for _, version := range []int{6, 8} {
		encode := func(r RoutedRequest) (uint32, error) {
			if version == 6 {
				m, err := EncodeRequest(r.Request, oracleFeatures, 1024)
				if err != nil {
					return 0, err
				}
				return binary.LittleEndian.Uint32(m.Front[8:]), nil
			}
			m, err := EncodeRequestV8(r, v8OracleFeatures, 1024)
			if err != nil {
				return 0, err
			}
			return binary.LittleEndian.Uint32(m.Front[32:]), nil
		}
		base := nativeV8Request("mutation")
		plain, err := encode(base)
		if err != nil || plain&uint32(FlagRetry) != 0 {
			t.Fatal("first attempt carries the retry flag", err)
		}
		retry := base
		retry.RetryAttempt = 3
		if got, err := encode(retry); err != nil || got != plain|uint32(FlagRetry) {
			t.Fatal("retry flag not set", version, got, err)
		}
		for _, bad := range []int32{-1, cephosd.MaxRetryAttempt + 1} {
			retry.RetryAttempt = bad
			if _, err := encode(retry); !errors.Is(err, ErrRequest) {
				t.Fatal("out-of-range retry attempt accepted", bad, err)
			}
		}
	}
}

func TestReplicaReadOperationAllowlist(t *testing.T) {
	for _, code := range []uint16{ceph.OSDOpRead, ceph.OSDOpStat, ceph.OSDOpGetXattr, ceph.OSDOpGetXattrs,
		ceph.OSDOpOmapGetKeys, ceph.OSDOpOmapGetValues, ceph.OSDOpOmapGetHeader, ceph.OSDOpOmapGetValuesByKeys,
		ceph.OSDOpMapExt, ceph.OSDOpChecksum, ceph.OSDOpSparseRead} {
		r := Request{BalanceReads: true, Operations: []Operation{{Code: code}}}
		if flags, err := requestReplicaFlags(r, FlagRead); err != nil || flags != FlagBalanceReads {
			t.Errorf("replica read %#x returned flags %#x, error %v", code, flags, err)
		}
	}
}
