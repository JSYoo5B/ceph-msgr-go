// Package cephmsgr provides native Go communication with explicitly targeted
// Ceph Tentacle MDS daemons over authenticated msgr2.1, on a control.Client:
// MDS commands, CephFS MDS sessions, the MON MDS map watches, and the OSD,
// MDS and MGR daemon roles. Targeted OSD connections and the MON OSD map watch
// are package client/osd. Callers own command construction, result
// interpretation and management policy. See README.md for the current
// verification status.
//
// The functions of this package take the control.Client that owns the
// connection: mds.Open, WatchFSMapUser, mds.WatchMaps and mds.ClientFeatures.
// The context that opens an MDS or MDS session handle bounds only that setup;
// the handle lives until its own Close, control.Client.Close or a terminal
// failure it reports. Any other context bounds only the call that receives
// it, with one exception: the context of a map watch (WatchFSMapUser,
// mds.WatchMaps) also bounds the returned MON subscription stream. A closed
// stream keeps an earlier terminal cause, such as an overflow or a source
// failure, instead of its closed error.
//
// A daemon command that fails after its transmission started returns a
// messenger.OutcomeUnknownError: the daemon may have executed it, and the
// client never sends it again on its own. CephFS MDS requests separate three
// cases. mds.Session.Submit returns once the request is queued, and the
// context of mds.RequestCall.Wait or WaitSafe bounds only that wait: it returns
// the bare context error while the call stays pending and can be waited on
// again. On a resumable MDS connection, Messenger resume retransmits
// unacknowledged frames of the same session with their original sequence and
// transaction ID; that is delivery of the same request, not a new one. Sending
// a request again (mds.Session.ResubmitForwarded after a forward) is always an
// explicit caller action. Only loss of the pending call, when the session ends
// before its reply, resolves it with a messenger.OutcomeUnknownError. Methods
// with other outcome rules, such as mds.Session.SendCaps, document them.
//
// The errors of the control API, such as control.ErrManagerChanged, are
// package control's, and those of the OSD connections are package
// client/osd's; this package defines only the errors of the connections it
// opens and does not redeclare, alias or forward any other name.
package cephmsgr
