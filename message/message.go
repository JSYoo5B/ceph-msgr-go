// Package message holds the Ceph Messenger message envelope: the header
// fields of one message and its three payload segments (Ceph v20.2.4
// src/msg/Message.h, ceph_msg_header2), independent of any message type.
//
// A Message is what a session sends and receives. Its payload segments are
// raw: the package does not decode or validate them, so a consumer can read
// the fields of a message a typed decoder does not cover, or build a message
// this library has no encoder for. Encoding a Message as a msgr2 frame and
// deciding which messages a session accepts belong to the messenger.
package message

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

// FrameSize is the logical length of m's msgr2 MESSAGE frame: the 41-byte
// header segment plus every payload segment, the sum a frame limit bounds.
func (m Message) FrameSize() uint64 {
	return 41 + uint64(len(m.Front)) + uint64(len(m.Middle)) + uint64(len(m.Data))
}
