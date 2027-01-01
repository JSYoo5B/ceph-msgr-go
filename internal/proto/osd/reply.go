package osd

import (
	"bytes"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"math"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// DecodeReply reads the Tentacle v6 reply selected when PGID64 is negotiated
// without NEW_OSDOPREPLY_ENCODING. It retains raw bytes and per-operation
// result/data metadata. Returned slices are owned by Reply.
// A decoded redirect is returned with ErrRedirect; it is never followed.
func DecodeReply(m message.Message, limit uint32) (Reply, error) {
	return decodeReply(m, limit, 6, false)
}

// TakeReply consumes an exclusively owned Session.Call result, even on
// error. The caller selects the negotiated v6 or v8 decoder before handing
// over the message and must not reuse any segment afterwards.
func TakeReply(m message.Message, limit uint32, version uint16) (Reply, error) {
	if version != 6 && version != 8 {
		return Reply{}, wire.ErrVersion
	}
	return decodeReply(m, limit, version, true)
}

func decodeReply(m message.Message, limit uint32, version uint16, owned bool) (decoded Reply, decodeErr error) {
	defer codec.WrapDecode("OSD reply", &decodeErr)
	var r Reply
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if _, err := boundedBytes(limit, 41, uint64(len(m.Front)), uint64(len(m.Middle)), uint64(len(m.Data))); err != nil {
		return r, err
	}
	// A secure frame can place all three segments in one allocation.
	// Detach the front (including redirect views) from a large read and
	// never keep a small data segment pinned to a larger prefix. Cap all
	// adopted slices at the wire boundary to hide padding and trailers.
	if owned && len(m.Middle) == 0 && len(m.Data) == 0 {
		r.RawFront, r.RawData = m.Front[:len(m.Front):len(m.Front)], bytes.Clone(m.Data)
	} else if owned && len(m.Middle) == 0 && len(m.Data) >= len(m.Front) {
		r.RawFront, r.RawData = bytes.Clone(m.Front), m.Data[:len(m.Data):len(m.Data)]
	} else {
		r.RawFront, r.RawData = bytes.Clone(m.Front), bytes.Clone(m.Data)
	}
	if m.Type != ceph.OSDOpReplyMessage || len(m.Middle) != 0 {
		return r, message.ErrFrame
	}
	if version == 6 {
		// The unnegotiated layout stays at 6/2 even with an optional hint.
		if m.Version != 6 || m.CompatVersion != 2 {
			return r, wire.ErrVersion
		}
	} else if err := codec.Compatible(m, 8, 8); err != nil {
		return r, err
	}
	d := wire.NewDecoderLimit(r.RawFront, limit)
	r.Object = d.String()
	r.PG = decodePG(d)
	r.Flags = d.U64()
	r.Result = int32(d.U32())
	r.LegacyVersion = decodeVersion(d)
	r.MapEpoch = d.U32()
	r.Operations = decodeOperations(d)
	r.RetryAttempt = int32(d.U32())
	decodeOperationResults(d, r.Operations)
	r.ReplayVersion = decodeVersion(d)
	r.UserVersion = d.U64()
	if version == 6 {
		r.Redirect = decodeRedirect(d)
	} else { // v8 alone replaces v6's always-present redirect structure with a bool
		// and a conditional structure. The native empty locator uses pool -1.
		r.Redirect = Redirect{Locator: cephosd.Locator{Pool: -1, Hash: -1}}
		redirect := d.Bool()
		if redirect {
			r.Redirect = decodeRedirect(d)
			// Current native encoding derives the flag from !redirect.empty().
			if r.Redirect.Empty() {
				d.Fail(message.ErrFrame)
			}
		}
	}
	// MOSDOpReply::encode_payload always appends Message::encode_trace,
	// including when the selected header version is 6.
	for i := range r.Trace {
		r.Trace[i] = d.U64()
	}
	// The legacy layout cannot announce an extension in the header.
	if err := d.Err(); err != nil {
		return r, err
	}
	if version == 8 && m.Version == 8 {
		if err := d.Done(); err != nil {
			return r, err
		}
	}
	if err := splitOperationData(r.RawData, limit, r.Operations); err != nil {
		if version == 8 {
			return r, fmt.Errorf("ceph osd v8 reply operation data: %w", err)
		}
		return r, fmt.Errorf("ceph osd reply operation data: %w", err)
	}
	if !r.Redirect.Empty() {
		return r, cephosd.ErrRedirect
	}
	return r, nil
}

func decodePG(d *wire.Decoder) PG {
	version := d.U8()
	pg := PG{Pool: d.U64(), Seed: d.U32()}
	preferred := d.U32()
	if version != 1 {
		d.Fail(wire.ErrVersion)
	}
	if preferred != math.MaxUint32 {
		d.Fail(message.ErrFrame)
	}
	return pg
}

func decodeVersion(d *wire.Decoder) Version {
	return Version{Version: d.U64(), Epoch: d.U32()}
}

func decodeLocator(d *wire.Decoder) cephosd.Locator {
	v, body := d.Struct(6)
	loc := cephosd.Locator{Pool: int64(body.U64())}
	preferred := body.U32()
	loc.Key, loc.Namespace = body.String(), body.String()
	loc.Hash = int64(body.U64())
	if v != 6 {
		body.Fail(wire.ErrVersion)
	}
	if preferred != math.MaxUint32 || loc.Hash < -1 || loc.Hash >= 0 && loc.Key != "" {
		body.Fail(message.ErrFrame)
	}
	d.Fail(body.Done())
	return loc
}

func decodeRedirect(d *wire.Decoder) Redirect {
	v, body := d.Struct(1)
	r := Redirect{Locator: decodeLocator(body)}
	r.Object = body.String()
	r.LegacyInstructions = body.Bytes()
	if v != 1 {
		body.Fail(wire.ErrVersion)
	}
	d.Fail(body.Done())
	return r
}
