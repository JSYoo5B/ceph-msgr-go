package daemoncore

import (
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func LinkState(l *messenger.Link) presence.LinkState {
	s := l.State()
	return presence.LinkState{Closed: s.Closed, Ready: s.Ready, Err: s.Err, Generation: s.Identity.Generation, Resumes: s.Resumes, Resets: s.Resets, Queued: s.Queued, Unacked: s.Unacked, InSeq: s.InSeq, OutSeq: s.OutSeq, Compression: s.Compression}
}
