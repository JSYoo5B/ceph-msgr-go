// Package maps declares the decoded data of the MON and MGR maps and
// messages the library reads or sends: the MgrMap, the MMgrBeacon content
// and the opaque MOSDMap envelope. The types are plain wire values for the
// supported layouts; decoding, version handling and admission are internal
// to this module, and the entry points in client/* and daemon/* send and
// receive these values. Nothing here applies a map.
//
// Client protocols cover Quincy through Umbrella. Daemon protocols cover
// Tentacle and Umbrella. The session selects the wire layout.
package maps
