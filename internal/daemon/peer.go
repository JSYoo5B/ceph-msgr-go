package daemon

import "github.com/JSYoo5B/ceph-msgr-go/messenger"

// The presence package installs its private peer constructor at initialization.
// Only the internal listener binds authenticated transports to public peers.
var peerFactory any

type factory[O, I, P any] func(O, I, bool, *messenger.Transport, messenger.Config) (*P, *messenger.Session)

func RegisterPeer[O, I, P any](f factory[O, I, P]) { peerFactory = f }
func BindPeer[O, I, P any](o O, id I, commands bool, tr *messenger.Transport, c messenger.Config) (*P, *messenger.Session) {
	return peerFactory.(factory[O, I, P])(o, id, commands, tr, c)
}
