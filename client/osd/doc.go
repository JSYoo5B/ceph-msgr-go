// Package osd provides native Go communication with explicitly targeted Ceph
// OSD daemons over authenticated msgr2.1, on a control.Client:
// bounded object requests, OSD and PG commands, watch and notify, and the MON
// OSD map watch and request. Callers own placement, command construction,
// result interpretation and management policy.
//
// The functions of this package take the control.Client that owns the
// connection: Open, WatchMaps and RequestMaps. The context that opens a
// Connection bounds only that setup; the handle lives until its own Close,
// control.Client.Close or a terminal failure it reports. Any other context
// bounds only the call that receives it, with one exception: the context of
// WatchMaps also bounds the returned MON subscription stream.
// Connection.WatchObject and NotifyObject use their context for registration
// only; canceling it afterwards changes neither the handle nor the remote
// registration. Closing the stream or the connection ends local delivery only
// and sends no UNWATCH. Only a successful Watch.Unwatch confirms that the OSD
// removed a watch: one that returns a messenger.OutcomeUnknownError may have
// removed it, and a watch whose connection ends without Unwatch can still
// expire on the OSD after its timeout. A closed stream keeps an earlier
// terminal cause, such as an overflow or a source failure, instead of its
// closed error.
//
// Drain unsolicited maps with Connection.NextMap, even if placement comes
// from elsewhere. Unread maps can fail the connection with ErrMapOverflow.
//
// An OSD command or request that fails after its transmission started returns
// a messenger.OutcomeUnknownError: the OSD may have executed it, and the
// client never sends it again on its own.
//
// The OSD profile that selects the request and reply encodings is
// control.OSDProfile, chosen in control.Options before Dial. Shared sentinel
// errors such as ceph.ErrFeatures are package ceph's, and the OSD protocol
// errors (ErrOperation, ErrRedirect) and constants are package ceph/osd's;
// this package defines only the errors of the connections it opens and does
// not redeclare, alias or forward any other name.
package osd
