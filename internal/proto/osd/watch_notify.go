package osd

import (
	"bytes"
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Implemented independently in Go. Wire format and semantics were
// determined from Ceph v20.2.4 7f793731f1b39eb4f465e960113d2363c311b964,
// include/rados.h, osdc/Objecter.h, messages/MWatchNotify.h and osd/Watch.cc.
// Upstream sources are LGPL-2.1; no implementation is copied.

// Data carries the notification or ACK blob; cephosd.WatchInput holds the wire metadata.
// The WATCH union is cookie u64, unused version u64 (zero), action u8,
// registration generation u32, timeout u32 and zeros; NOTIFY carries the
// cookie and an input of protocol u32 (1), timeout u32 and a length-prefixed
// blob, and its success output is the notify ID; NOTIFY_ACK has a zero union
// and an input of notify ID, cookie and a length-prefixed reply. The legacy
// WATCH action 1 is refused. Each is a single head operation without flags or
// snapshot input. MWatchNotify is accepted only as the current header and
// payload version, with the front blob kept apart from the message data;
// unknown opcodes or malformed fields fail the session. The event carries no
// registration generation or object, so the receiver binds it to the
// authenticated source session.

func IsWatchOperation(code uint16) bool {
	return code == ceph.OSDOpWatch || code == ceph.OSDOpNotify || code == ceph.OSDOpNotifyAck
}

func validateWatchOperation(op Operation, limit uint32) (uint64, uint64, error) {
	if !IsWatchOperation(op.Code) {
		return 0, 0, cephosd.ErrOperation
	}
	if op.Flags != 0 {
		return 0, 0, cephosd.ErrOperation
	}
	if op.Offset != 0 || op.Length != 0 || op.Version != 0 || op.Snap != 0 || op.Xattr != (XattrInput{}) || !omapInputEmpty(op.Omap) || op.Class != (ClassInput{}) || op.AllocHint != (AllocHintInput{}) || op.ListSnaps != (ListSnapsInput{}) || op.ListWatchers != (ListWatchersInput{}) || op.MapExt != (MapExtInput{}) || op.Checksum != (cephosd.ChecksumInput{}) {
		return 0, 0, ErrRequest
	}
	w := op.Watch
	var size uint64
	mode := uint64(FlagRead)
	switch op.Code {
	case ceph.OSDOpWatch:
		if w.NotifyID != 0 || w.ProtocolVersion != 0 || w.Version != 0 || len(op.Data) != 0 {
			return 0, 0, ErrRequest
		}
		switch w.Action {
		case cephosd.WatchRegister, cephosd.WatchReconnect, cephosd.WatchPing, cephosd.WatchUnwatch:
		default:
			return 0, 0, cephosd.ErrOperation
		}
		mode = FlagWrite
	case ceph.OSDOpNotify:
		if w.Action != 0 || w.Generation != 0 || w.NotifyID != 0 || w.Version != 0 || w.ProtocolVersion != 1 {
			return 0, 0, ErrRequest
		}
		size = 12 + uint64(len(op.Data))
	case ceph.OSDOpNotifyAck:
		if w.Action != 0 || w.Generation != 0 || w.TimeoutSeconds != 0 || w.ProtocolVersion != 0 || w.Version != 0 || w.NotifyID == 0 {
			return 0, 0, ErrRequest
		}
		size = 20 + uint64(len(op.Data))
	}
	if size > uint64(limit) {
		return 0, 0, wire.ErrLimit
	}
	return mode, size, nil
}

func EncodeWatchUnion(e *wire.Encoder, op Operation) {
	w := op.Watch
	switch op.Code {
	case ceph.OSDOpWatch:
		e.U64(w.Cookie)
		e.U64(w.Version)
		e.U8(w.Action)
		e.U32(w.Generation)
		e.U32(w.TimeoutSeconds)
		e.Raw(make([]byte, 3))
	case ceph.OSDOpNotify:
		e.U64(w.Cookie)
		e.Raw(make([]byte, 20))
	case ceph.OSDOpNotifyAck:
		e.Raw(make([]byte, 28))
	}
}

func decodeWatchUnion(d *wire.Decoder, code uint16) cephosd.WatchInput {
	var w cephosd.WatchInput
	n := uint32(28)
	if code == ceph.OSDOpWatch {
		w.Cookie = d.U64()
		w.Version = d.U64()
		w.Action = d.U8()
		w.Generation = d.U32()
		w.TimeoutSeconds = d.U32()
		n = 3
	}
	if code == ceph.OSDOpNotify {
		w.Cookie = d.U64()
		n = 20
	}
	for _, b := range d.Raw(n) {
		if b != 0 {
			d.Fail(message.ErrFrame)
		}
	}
	return w
}

func appendWatchData(dst []byte, op Operation) []byte {
	e := wire.Encoder{Data: dst}
	switch op.Code {
	case ceph.OSDOpNotify:
		e.U32(op.Watch.ProtocolVersion)
		e.U32(op.Watch.TimeoutSeconds)
		e.Bytes(op.Data)
	case ceph.OSDOpNotifyAck:
		e.U64(op.Watch.NotifyID)
		e.U64(op.Watch.Cookie)
		e.Bytes(op.Data)
	}
	return e.Data
}

func watchDataBytes(op Operation) uint64 {
	switch op.Code {
	case ceph.OSDOpNotify:
		return 12 + uint64(len(op.Data))
	case ceph.OSDOpNotifyAck:
		return 20 + uint64(len(op.Data))
	}
	return 0
}

// validateWatchReply checks the echoed operation and its permitted output.
func validateWatchReply(requested Operation, reply OperationResult, policy outputPolicy) error {
	success := policy.success
	if !success && (len(reply.Data) != 0 || reply.PayloadLength != 0) {
		return errFailedOutput
	}
	w := requested.Watch
	if requested.Code == ceph.OSDOpNotify {
		w = cephosd.WatchInput{Cookie: w.Cookie}
	}
	if requested.Code == ceph.OSDOpNotifyAck {
		w = cephosd.WatchInput{}
	}
	if reply.Code != requested.Code || reply.Watch != w || reply.Offset != 0 || reply.Length != 0 || reply.TruncateSize != 0 || reply.TruncateSequence != 0 {
		return errors.New("OSD watch operation reply differs from request")
	}
	want := uint32(0)
	if requested.Code == ceph.OSDOpNotify && success {
		want = 8
	}
	if reply.PayloadLength != want || len(reply.Data) != int(want) {
		return errors.New("OSD watch operation reply has invalid output")
	}
	return nil
}

type WatchEvent struct {
	Opcode                                      uint8
	Cookie, Version, NotifyID, NotifierGlobalID uint64
	ReturnCode                                  int32
	Payload, RawFront, RawData                  []byte
	Replies                                     []cephosd.NotifyReply
	Missed                                      []cephosd.NotifyIdentity
}

// DecodeWatchEvent accepts only the current Tentacle v3 event envelope and
// keeps front notification bytes separate from completion message data.
func DecodeWatchEvent(m message.Message, limit uint32) (WatchEvent, error) {
	var event WatchEvent
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if _, err := boundedBytes(limit, 41, uint64(len(m.Front)), uint64(len(m.Middle)), uint64(len(m.Data))); err != nil {
		return event, err
	}
	if m.Type != ceph.WatchNotifyMessage || len(m.Middle) != 0 {
		return event, message.ErrFrame
	}
	if m.Version != 3 || m.CompatVersion != 1 {
		return event, wire.ErrVersion
	}
	event.RawFront, event.RawData = bytes.Clone(m.Front), bytes.Clone(m.Data)
	d := wire.NewDecoderLimit(event.RawFront, limit)
	if d.U8() != 1 {
		d.Fail(wire.ErrVersion)
	}
	event.Opcode = d.U8()
	event.Cookie = d.U64()
	event.Version = d.U64()
	event.NotifyID = d.U64()
	event.Payload = d.Bytes()
	event.ReturnCode = int32(d.U32())
	event.NotifierGlobalID = d.U64()
	if err := d.Done(); err != nil {
		return event, err
	}
	switch event.Opcode {
	case cephosd.WatchEventNotify, cephosd.WatchEventDisconnect:
		if len(event.RawData) != 0 {
			return event, message.ErrFrame
		}
	case cephosd.WatchEventComplete:
		if len(event.Payload) != 0 {
			return event, message.ErrFrame
		}
		data := wire.NewDecoderLimit(event.RawData, limit)
		// No replies or missed watchers decode as nil.
		n := data.Count(20, 65536)
		if n > 0 {
			event.Replies = make([]cephosd.NotifyReply, n)
		}
		var previous cephosd.NotifyIdentity
		for i := range event.Replies {
			id := cephosd.NotifyIdentity{GlobalID: data.U64(), Cookie: data.U64()}
			if i > 0 && (id.GlobalID < previous.GlobalID || id.GlobalID == previous.GlobalID && id.Cookie <= previous.Cookie) {
				data.Fail(message.ErrFrame)
			}
			event.Replies[i] = cephosd.NotifyReply{NotifyIdentity: id, Data: data.Bytes()}
			previous = id
		}
		n = data.Count(16, 65536)
		if n > 0 {
			event.Missed = make([]cephosd.NotifyIdentity, n)
		}
		for i := range event.Missed {
			event.Missed[i] = cephosd.NotifyIdentity{GlobalID: data.U64(), Cookie: data.U64()}
		}
		if err := data.Done(); err != nil {
			return event, err
		}
	default:
		return event, cephosd.ErrOperation
	}
	return event, nil
}
