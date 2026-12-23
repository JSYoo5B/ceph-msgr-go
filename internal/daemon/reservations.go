package daemon

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

// Reservations counts distinct lossless keys during setup. Dials and
// accepts share an open slot, but only accepts reserve pending space.
// The zero value is ready for use under the owning messenger's lock.
type Reservations struct {
	all, incoming map[ceph.Address]int
}

// Hold adds one reference for a dial or an incoming handshake.
func (r *Reservations) Hold(key ceph.Address, incoming bool) {
	if r.all == nil {
		r.all = make(map[ceph.Address]int)
		r.incoming = make(map[ceph.Address]int)
	}
	r.all[key]++
	if incoming {
		r.incoming[key]++
	}
}

// Release drops one matching Hold.
func (r *Reservations) Release(key ceph.Address, incoming bool) {
	if r.all[key]--; r.all[key] == 0 {
		delete(r.all, key)
	}
	if incoming {
		if r.incoming[key]--; r.incoming[key] == 0 {
			delete(r.incoming, key)
		}
	}
}

// Others returns the open and pending slots reserved by other keys.
func (r *Reservations) Others(key ceph.Address) (open, pending int) {
	open, pending = len(r.all), len(r.incoming)
	if r.all[key] > 0 {
		open--
	}
	if r.incoming[key] > 0 {
		pending--
	}
	return open, pending
}
