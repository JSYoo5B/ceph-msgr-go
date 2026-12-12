package daemoncore

import (
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
)

// credentials is a daemon's CephX state: the authentication state its
// tickets and authorizers come from, with the schedule and count of its
// in-session renewals, and the rotating-secret ring of its own service,
// with what published the held set and how many verified replies were not
// published. The daemon's lock guards it; its methods are called with that
// lock held.
type credentials struct {
	auth         *cephx.Client // Published snapshots are immutable.
	lastRenewal  time.Time
	lastRotating time.Time
	renewals     uint64

	ring           cephx.RotatingSecrets
	ringGeneration uint64
	invalidations  uint64
	ringSession    uint64
	ringReceived   time.Time
	staleRotating  uint64
}

// ticket returns a copy of the held authentication state for building
// service authorizers.
func (c *credentials) ticket() *cephx.Client { return connect.CopyAuth(c.auth) }

// rotatingKey returns the held rotating secret of exactly id.
func (c *credentials) rotatingKey(id uint64) (cephx.Key, bool) { return c.ring.Lookup(id) }

// rotatingKeys describes the held rotating secrets without key material.
func (c *credentials) rotatingKeys() presence.RotatingKeys {
	keys := presence.RotatingKeys{MaxVersion: c.ring.MaxVersion, Generation: c.ringGeneration, Invalidations: c.invalidations, MonitorGeneration: c.ringSession, Received: c.ringReceived}
	for _, key := range c.ring.Keys {
		keys.Keys = append(keys.Keys, presence.RotatingKey{ID: key.ID, Expires: key.Expires})
	}
	return keys
}

// published returns the held set when it is not empty and its Generation
// exceeds after (Daemon.WaitRotatingKeys).
func (c *credentials) published(after uint64) (presence.RotatingKeys, bool) {
	if c.ringGeneration > after && len(c.ring.Keys) > 0 {
		return c.rotatingKeys(), true
	}
	return presence.RotatingKeys{}, false
}

// tickets describes the held service tickets without key or ticket
// material, in the order auth, mon, osd, mds, mgr.
func (c *credentials) tickets() []presence.Ticket {
	var tickets []presence.Ticket
	names := map[uint32]string{ceph.EntityTypeAuth: "auth", ceph.EntityTypeMon: "mon", ceph.EntityTypeOSD: "osd", ceph.EntityTypeMDS: "mds", ceph.EntityTypeMgr: "mgr"}
	for _, service := range []uint32{ceph.EntityTypeAuth, ceph.EntityTypeMon, ceph.EntityTypeOSD, ceph.EntityTypeMDS, ceph.EntityTypeMgr} {
		if ticket, ok := c.auth.Tickets[service]; ok {
			tickets = append(tickets, presence.Ticket{Service: names[service], SecretID: ticket.SecretID, Expires: ticket.Expires, RenewAfter: ticket.RenewAfter})
		}
	}
	return tickets
}

// invalidate discards the held set and the service tickets once an auth
// epoch increased; requests sent before can no longer publish
// (daemonAuthRequest.invalidations).
func (c *credentials) invalidate() {
	c.ring = cephx.RotatingSecrets{}
	c.invalidations++
	c.auth = connect.InvalidateAuthTickets(c.auth)
}

// renewed publishes the state of an accepted in-session renewal.
func (c *credentials) renewed(auth *cephx.Client) {
	c.auth = auth
	c.renewals++
}

// publish publishes the rotating set a reply on MON session generation
// carried.
func (c *credentials) publish(ring cephx.RotatingSecrets, generation uint64) {
	c.ring = ring
	c.ringGeneration++
	c.ringSession = generation
	c.ringReceived = time.Now()
}
