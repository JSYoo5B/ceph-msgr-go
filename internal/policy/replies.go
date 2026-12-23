package policy

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

// Replies returns the Ceph request-to-reply message types that complete
// the calls a client or daemon role issues on a messenger session, in the
// form messenger.Config.Replies takes. Each call returns a new map, so a
// caller cannot change the table another session uses.
func Replies() map[uint16]uint16 {
	return map[uint16]uint16{
		ceph.MonCommandMessage:    ceph.MonCommandReplyMessage,
		ceph.MgrCommandMessage:    ceph.MgrCommandReplyMessage,
		ceph.TellCommandMessage:   ceph.TellCommandReplyMessage,
		ceph.OSDOpMessage:         ceph.OSDOpReplyMessage,
		ceph.PoolOpMessage:        ceph.PoolOpReplyMessage,
		ceph.GetPoolStatsMessage:  ceph.GetPoolStatsReplyMessage,
		ceph.StatfsMessage:        ceph.StatfsReplyMessage,
		ceph.MonGetVersionMessage: ceph.MonGetVersionReplyMessage,
	}
}
