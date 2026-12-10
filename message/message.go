// Package message holds the Ceph Messenger message envelope: the header
// fields of one message and its three payload segments (Ceph v20.2.4
// src/msg/Message.h, ceph_msg_header2), independent of any message type.
//
// A Message is what a session sends and receives. Its payload segments are
// raw: the package does not decode or validate them, so a consumer can read
// the fields of a message a typed decoder does not cover, or build a message
// this library has no encoder for. The package also encodes and decodes the
// msgr2 message header segment, so a message converts to and from the four
// segments of a MESSAGE frame; framing those segments (preamble, alignment,
// checksums, encryption) and deciding which messages a session accepts belong
// to the messenger.
package message

import "github.com/JSYoo5B/ceph-msgr-go/wire"

// HeaderSize is the length of the msgr2 message header segment
// (ceph_msg_header2).
const HeaderSize = 41

// Message is one Messenger message.
type Message struct {
	// Sequence and AckSequence are the session's message sequence and the
	// highest sequence it acknowledges; Transaction is the request ID that
	// pairs a reply with its request (0 when the type has none).
	Sequence, Transaction, AckSequence uint64
	// Type is the Ceph message type; Version and CompatVersion are its
	// header version and the oldest version a decoder needs to read it.
	Type, Priority, Version, CompatVersion uint16
	// Front, Middle and Data are the payload segments, unchanged.
	Front, Middle, Data []byte
}

// FrameSize is the logical length of m's msgr2 MESSAGE frame: the header
// segment plus every payload segment, the sum a frame limit bounds.
func (m Message) FrameSize() uint64 {
	return HeaderSize + uint64(len(m.Front)) + uint64(len(m.Middle)) + uint64(len(m.Data))
}

// Segments returns the four segments of m's msgr2 MESSAGE frame: the
// ceph_msg_header2 header, then Front, Middle and Data unchanged. The header
// has zero padding and reserved fields, an unused data offset and the
// CEPH_MSG_FOOTER_COMPLETE flag.
func (m Message) Segments() [][]byte {
	e := wire.Encoder{}
	e.U64(m.Sequence)
	e.U64(m.Transaction)
	e.U16(m.Type)
	e.U16(m.Priority)
	e.U16(m.Version)
	e.U32(0)
	e.U16(0)
	e.U64(m.AckSequence)
	e.U8(1) // CEPH_MSG_FOOTER_COMPLETE
	e.U16(m.CompatVersion)
	e.U16(0)
	return [][]byte{e.Data, m.Front, m.Middle, m.Data}
}

// Decode returns the message carried by the segments of a msgr2 MESSAGE
// frame. The first segment must be a header of HeaderSize bytes with zero
// padding and reserved fields and a compat version not above the version;
// otherwise Decode returns ErrFrame. Missing payload segments are empty, and
// the payload segments are kept, not copied.
func Decode(segments [][]byte) (Message, error) {
	var m Message
	if len(segments) < 1 || len(segments[0]) != HeaderSize {
		return m, ErrFrame
	}
	d := wire.NewDecoder(segments[0])
	m.Sequence = d.U64()
	m.Transaction = d.U64()
	m.Type = d.U16()
	m.Priority = d.U16()
	m.Version = d.U16()
	padding := d.U32()
	d.U16()
	m.AckSequence = d.U64()
	d.U8()
	m.CompatVersion = d.U16()
	reserved := d.U16()
	if padding != 0 || reserved != 0 || m.CompatVersion > m.Version {
		return m, ErrFrame
	}
	if len(segments) > 1 {
		m.Front = segments[1]
	}
	if len(segments) > 2 {
		m.Middle = segments[2]
	}
	if len(segments) > 3 {
		m.Data = segments[3]
	}
	return m, d.Done()
}
