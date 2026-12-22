// Package osd declares the decoded data of the OSD wire messages the library
// sends and receives: object request and reply constants, OSD control
// messages to the MON (MOSDBoot, MOSDFailure, MOSDPGTemp and the others), and
// the OSD-to-OSD heartbeat, peering, replication, scrub and erasure-code
// sub-operation messages. The types are plain wire values of the pinned
// Ceph v20.2.4 reference, with raw fields for the structures the library does not
// decode. Encoding, version handling, feature gates and admission are internal
// to this module, and the entry points in client/* and daemon/* send and
// receive these values.
//
// PaxosVersion in an OSD control message is the PaxosServiceMessage version
// a stock OSD sets to its current OSDMap epoch; a MON holds a message whose
// version it has not committed until it has.
package osd
