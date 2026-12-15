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
