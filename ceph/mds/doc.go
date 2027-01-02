// Package mds declares the decoded data of the MDS wire messages the library
// sends and receives: FSMap, FSMapUser and MDSMap, the client session,
// request, reply, capability, lease, snapshot, quota and reconnect messages,
// the MDS control messages to the MON, and the MDS-to-MDS cache, migrator
// and peer messages. The types are plain wire values for the supported
// layouts, with raw fields for the structures the library does not decode;
// they are not filesystem state. Encoding, version handling, feature gates
// and admission are internal to this module, and the entry points in
// client/mds and daemon/mds send and receive these values.
//
// Client protocols cover Quincy through Umbrella. Daemon protocols cover
// Tentacle and Umbrella. The session selects the wire layout.
package mds
