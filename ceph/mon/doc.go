// Package mon declares the decoded data of the MON protocol messages the
// library exchanges with a MON or as a MON. These include subscriptions,
// key-value updates, commands, versions, statfs, pool and log messages and the
// MON-to-MON quorum, Paxos, election, sync, forward and scrub messages. The
// types are plain wire values of the pinned Ceph v20.2.4 reference, with raw fields
// for the structures the library does not decode. Encoding, version handling,
// feature gates and admission are internal to this module, and the entry
// points in daemon/* send and receive these values.
package mon
