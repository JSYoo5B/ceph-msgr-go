package mon

import (
	"bytes"
	"fmt"
	"strings"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func kvAscending(entries []cephmon.KVEntry) bool {
	return codec.Ascending(entries, func(a, b cephmon.KVEntry) int { return strings.Compare(a.Key, b.Key) })
}

// EncodeKVData builds MKVData 1/1 within the frame limit. It rejects
// unsorted or duplicate keys and deletions with a value. The Go codec was
// written independently. Layout determined from Ceph v20.2.4 (LGPL-2.1),
// commit 7f793731f1b39eb4f465e960113d2363c311b964, src/messages/MKVData.h.
func EncodeKVData(v cephmon.KVData, limit uint32) (message.Message, error) {
	if len(v.Entries) > codec.MaxMonEntries {
		return message.Message{}, fmt.Errorf("%w: %d key-value entries", ceph.ErrMonMessageContent, len(v.Entries))
	}
	if !kvAscending(v.Entries) {
		return message.Message{}, fmt.Errorf("%w: keys are not strictly ascending", ceph.ErrMonMessageContent)
	}
	e := codec.NewMonEncoder(limit)
	e.U64(v.Version)
	e.String(v.Prefix)
	e.Bool(v.Incremental)
	e.U32(uint32(len(v.Entries)))
	for _, entry := range v.Entries {
		if entry.Deleted && len(entry.Value) != 0 {
			return message.Message{}, fmt.Errorf("%w: deleted key has a value", ceph.ErrMonMessageContent)
		}
		e.String(entry.Key)
		e.Bool(!entry.Deleted)
		if !entry.Deleted {
			e.Bytes(entry.Value)
		}
		if err := e.Err(); err != nil {
			return message.Message{}, err
		}
	}
	return e.Message(codec.Header{Type: ceph.KVDataMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeKVData reads MKVData 1/1. Values are copies.
func DecodeKVData(m message.Message, limit uint32) (v cephmon.KVData, err error) {
	defer codec.AbortDecode("MKVData", &v, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.KVDataMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return v, err
	}
	v.Version, v.Prefix, v.Incremental = d.U64(), d.String(), d.U8() != 0
	n := d.Count(5, codec.MaxMonEntries) // A key length and the presence byte.
	v.Entries = make([]cephmon.KVEntry, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		entry := cephmon.KVEntry{Key: d.String(), Deleted: d.U8() == 0}
		if !entry.Deleted {
			entry.Value = bytes.Clone(d.Bytes())
		}
		v.Entries = append(v.Entries, entry)
	}
	if err := d.Done(); err != nil {
		return cephmon.KVData{}, err
	}
	if !kvAscending(v.Entries) {
		return cephmon.KVData{}, fmt.Errorf("%w: keys not strictly ascending", message.ErrFrame)
	}
	return v, nil
}
