// Package cephmsgr provides the OSD, MDS and MGR daemon roles of native Go
// Ceph Tentacle communication over authenticated msgr2.1: their MON and MGR
// control channels, their accepting sessions and their daemon-to-daemon
// messages. Targeted CLIENT connections are packages client/osd and
// client/mds, on a control.Client. The consumer supplies each role's decisions
// and data; this package provides wire encoding, identity, authentication,
// sessions and bounded delivery. See README.md for the current verification
// status.
//
// A daemon command that fails after its transmission started returns a
// messenger.OutcomeUnknownError: the daemon may have executed it, and the
// role never sends it again on its own. The types the daemon roles share with
// the CLIENT side, such as mds.Caps, mds.Lease, mds.MapUpdate and osd.Reply,
// are those of packages client/mds and client/osd.
//
// The errors of the control API, such as control.ErrManagerChanged, are
// package control's, and those of the CLIENT connections are packages
// client/osd's and client/mds's; this package defines only the errors of the
// roles it implements and does not redeclare, alias or forward any other
// name.
package cephmsgr
