// Package mds provides native Go communication with explicitly targeted Ceph
// MDS daemons over authenticated msgr2.1, on a control.Client: MDS
// commands, CephFS MDS sessions with their requests, capabilities and
// reconnect, and the MON FSMap, FSMapUser and MDSMap watches. Callers own command
// construction, result interpretation and path, inode, cache and writeback
// state. For asynchronous directory operations, Session.Submit validates
// a caller-selected inode against the granting call. The caller owns
// allocation and late failures. SessionOptions.EnableMetrics allows explicit
// rank-zero reports with Session.SendMetrics. The caller owns measurement
// and timing. Renewal checks liveness without repeating REQUEST_OPEN.
//
// The functions of this package take the control.Client that owns the
// connection: Open, WatchFSMap, WatchFSMapUser, WatchMaps and ClientFeatures. The context
// that opens a Connection or a Session bounds only that setup; the handle
// lives until its own Close, control.Client.Close or a terminal failure it
// reports. Any other context bounds only the call that receives it, with one
// exception: the context of a map watch (WatchFSMap, WatchFSMapUser, WatchMaps) also
// bounds the returned MON subscription stream. A closed stream keeps an
// earlier terminal cause, such as an overflow or a source failure, instead of
// its closed error.
//
// An MDS command that fails after its transmission started returns a
// messenger.OutcomeUnknownError: the MDS may have executed it, and the client
// never sends it again on its own. CephFS requests separate three cases.
// Session.Submit returns once the request is queued, and the context of
// RequestCall.Wait or WaitSafe bounds only that wait: it returns the bare
// context error while the call stays pending and can be waited on again. On a
// resumable MDS connection, Messenger resume retransmits unacknowledged
// frames of the same session with their original sequence and transaction
// ID; that is delivery of the same request, not a new one. Sending a request
// again (Session.ResubmitForwarded after a forward) is always an explicit
// caller action. Only loss of the pending call, when the session ends before
// its reply, resolves it with a messenger.OutcomeUnknownError. Methods with
// other outcome rules, such as Session.SendCaps, document them.
//
// The errors of the control API, such as control.ErrManagerChanged, are
// package control's; this package defines only the errors of the connections
// it opens and does not redeclare, alias or forward any other name.
//
// Merge replies from RequestCall.Wait and pushes from Session.Next in
// Arrival order. A capability message's IssueSeq identifies the cap
// sequence in the last reply that issued the cap. Apply that reply first.
// Otherwise the consumer can miss a revoke acknowledgement, leaving the
// MDS lock transition and requests behind it waiting indefinitely.
//
// Stock MDS sessions have exercised SESSION_RETRY and SESSION_RETRY_GLOBAL.
// Only synthetic peers have checked the global sequence across two Messenger
// resumes and a fresh connection to the same MDS address. In that test, when
// the peer sends SESSION_RETRY_GLOBAL during resume, both the retry and the
// fresh connection use sequence numbers above the peer's value.
//
// The client refuses WAIT, covered by native frame vectors and synthetic
// handshakes. A racing RETRY_GLOBAL, session event overflow and cancellation
// during OPEN have no live evidence.
package mds
