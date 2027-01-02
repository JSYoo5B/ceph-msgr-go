// Package mgr declares the decoded data of the MGR protocol messages the
// library sends and receives: a daemon's MMgrOpen, MMgrReport, MMgrUpdate
// and MPGStats to the MGR, the MGR's MMgrConfigure, and the MGR's
// MMonMgrReport to the MON. The types are plain wire values for the
// supported layouts, with raw fields for the structures the library does not
// decode. Encoding, version handling and admission are internal to this
// module, and the entry points in daemon/* send and receive these values.
//
// Client protocols cover Quincy through Umbrella. Daemon protocols cover
// Tentacle and Umbrella. The session selects the wire layout.
package mgr
