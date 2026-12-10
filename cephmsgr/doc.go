// Package cephmsgr provides native Go communication with explicitly targeted
// Ceph Tentacle OSD and MDS daemons over authenticated msgr2.1, on a
// control.Client: bounded object requests, OSD and MDS commands, CephFS MDS
// sessions, the MON OSD and MDS map watches, and the OSD, MDS and MGR daemon
// roles. Callers own command construction, result interpretation and
// management policy. See README.md for the current verification status.
//
// The functions of this package take the control.Client that owns the
// connection: osd.Open, OpenMDS, osd.WatchMaps, osd.RequestMaps, WatchFSMapUser,
// WatchMDSMaps and MDSClientFeatures. The context that opens an OSD, MDS or
// MDS session handle bounds only that setup; the handle lives until its own
// Close, control.Client.Close or a terminal failure it reports. Any other
// context bounds only the call that receives it, with one exception: the
// context of a map watch (osd.WatchMaps, WatchFSMapUser, WatchMDSMaps) also
// bounds the returned MON subscription stream. osd.Connection.WatchObject and
// NotifyObject use their context for registration only; canceling it
// afterwards changes neither the handle nor the remote registration. Closing
// the stream or the OSD connection ends local delivery only and sends no
// UNWATCH. Only a successful osd.Watch.Unwatch confirms that the OSD removed a
// watch: one that returns a messenger.OutcomeUnknownError may have removed it,
// and a watch whose connection ends without Unwatch can still expire on the
// OSD after its timeout. A closed stream keeps an earlier terminal cause, such
// as an overflow or a source failure, instead of its closed error.
//
// A daemon command or an OSD request that fails after its transmission started
// returns a messenger.OutcomeUnknownError: the daemon may have executed it, and
// the client never sends it again on its own. CephFS MDS requests separate
// three cases. MDSSession.Submit returns once the request is queued, and the
// context of MDSRequestCall.Wait or WaitSafe bounds only that wait: it returns
// the bare context error while the call stays pending and can be waited on
// again. On a resumable MDS connection, Messenger resume retransmits
// unacknowledged frames of the same session with their original sequence and
// transaction ID; that is delivery of the same request, not a new one. Sending
// a request again (MDSSession.ResubmitForwarded after a forward) is always an
// explicit caller action. Only loss of the pending call, when the session ends
// before its reply, resolves it with a messenger.OutcomeUnknownError. Methods
// with other outcome rules, such as MDSSession.SendCaps, document them.
//
// The errors of the control API, such as control.ErrManagerChanged, are
// package control's; this package defines only the errors of the connections
// it opens and does not redeclare, alias or forward any other name.
package cephmsgr
