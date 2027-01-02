// Package control provides native Go control of a Ceph cluster over
// authenticated msgr2.1: Dial authenticates to the MONs and returns a Client
// that sends raw MON and MGR commands and tells (also to a named MON or MGR),
// pings a MON, follows the config, digest, log and service map subscriptions,
// reads the MON and MGR maps and blocks until they advance, and sends statfs
// and pool operations. Callers own command construction, result
// interpretation and management policy. No Ceph installation is required on
// the client host.
//
// Dial requires min_mon_release >= 17 (Quincy). During upgrades the
// monitor floor says nothing about the OSDs serving a particular pool.
// Choose a profile all of them can read. Changing the profile requires a
// new Client. After a manager change, reopen a service registration on
// the new manager. An MDS replacement requires an explicit reconnect
// using the new rank address and the caller's retained session state.
//
// Dial returns a Client that lives until Close. A context bounds only the call
// that receives it, with one exception: the context of a Client Watch method
// (WatchConfig, WatchDigest, WatchLogs, WatchServiceMap) also bounds the
// returned MON subscription stream. A closed stream keeps an earlier terminal
// cause, such as an overflow or a source failure, instead of its closed error.
//
// A command that fails after its transmission started returns a
// messenger.OutcomeUnknownError: the daemon may have executed it, and the
// client never sends it again on its own.
//
// The Client is also the handle that the lower connection kinds of this
// module open on: packages client/osd and client/mds open OSD and MDS connections and the MON
// OSD and MDS map watches on a Client, and package mgrservice registers MGR
// services on one. They keep their state beside the client core, never in
// fields of Client, and this package imports none of them.
//
// The command vocabulary (Key, Command, Result, CommandError) is package
// ceph's, and the Messenger outcomes and the connection mode are package
// messenger's: messenger.ConnectionMode, messenger.OutcomeUnknownError,
// messenger.ErrClosed, messenger.ErrLimitExceeded,
// messenger.ErrKeepaliveTimeout and messenger.ErrNotSent. This package defines
// the errors of its own API, such as ErrManagerChanged. No package of this
// module, including the client core in internal/client, redeclares, aliases or
// forwards these names: internal code returns those values, and this package
// passes the sentinels only it defines to the core. errors.Is and errors.As
// therefore match a public name whichever package produced the error.
//
// For ticket renewal the client tries the healthy admitting MON first,
// requesting its existing GlobalID. Configured seeds and learned MonMap
// addresses provide alternatives. Refusal by every target ends attached
// sessions and watches. The client continues to seek admission. A refusal
// mixed with a timeout leaves healthy sessions and watches intact.
// MON, MGR and OSD sessions do not resume
// by cookie. Ending a local wait cannot establish remote rollback.
//
// The client offers only the selected connection mode. Both modes
// authenticate the transcript with CephX. Secure mode encrypts subsequent
// traffic. CRC mode uses CRC32C for corruption detection and leaves the
// traffic unencrypted. If the peer advertises compression in CRC mode,
// the client offers snappy and zstd and honors the peer's selection.
// The frame limit bounds decompression before allocation. There is no
// secure-mode compression or zlib codec. The pinned daemons declined
// compression in client tests. The reference daemon selects it only for OSD peers.
package control
