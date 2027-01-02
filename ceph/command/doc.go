// Package command declares the decoded data of the command messages every
// Ceph daemon answers (MMonCommand, MMgrCommand and MCommand). The types are
// plain wire values for the supported layouts; encoding, version handling
// and admission are internal to this module, and the entry points in
// client/* and daemon/* send and receive these values.
//
// Client protocols cover Quincy through Umbrella. Daemon protocols cover
// Tentacle and Umbrella. The session selects the wire layout.
package command
