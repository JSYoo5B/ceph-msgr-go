package osd

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ErrIdentityChanged means the authenticated client identity has changed.
var ErrIdentityChanged = errors.New("ceph: OSD connection belongs to an earlier client identity")

// ErrConnectionLimit means the client has no free OSD connection slot.
var ErrConnectionLimit = errors.New("ceph: OSD connection limit reached")

// ErrTargetChanged means the same OSD ID is already bound to another target.
var ErrTargetChanged = errors.New("ceph: OSD ID already has a different connection target")

// Target is chosen by the caller's routing layer. ID is the nonnegative OSD
// number, including osd.0. Address is a numeric Messenger v2 IP:port with an
// optional v2: prefix and /nonce suffix. IPv6 is bracketed; zones are unsupported.
// Unlike stateful MDS targets, lossy OSD targets permit omitted nonces
// and unspecified IPs. The caller selects a reachable address from its map.
type Target struct {
	ID      int32
	Address string
}

// Compression reports the negotiated msgr2.1 onwire method on this OSD
// connection: "" (none), "snappy" or "zstd".
func (o *Connection) Compression() string {
	o.client.core.Mu.Lock()
	defer o.client.core.Mu.Unlock()
	return connect.CompressionName(o.compression)
}

// Connection is a client-owned, explicitly targeted lossy Messenger session
// to one OSD. Open creates it and requires control.Options.EnableOSD
// before control.Dial, plus a Target that the caller selected from its
// own cluster map.
// The client calculates no placement, follows no redirect and resubmits no
// request automatically; replies carry the wire placement and epoch fields
// for the caller's routing layer.
//
// Open returns one shared handle for the same OSD ID and wire address, so
// Close by any holder ends it for all of them. A different address for an
// open OSD ID fails with ErrTargetChanged until the old handle is closed.
// Close releases the MaxOSDConnections slot and waits for cleanup; a request
// whose transmission had started then returns a messenger.OutcomeUnknownError.
// control.Client.Close also ends the handle. A failed handle stays failed and is never
// reconnected, and its requests are never replayed: Close it and call Open
// again for a fresh connection.
//
// Every OSD connection of a client, including one opened again after Close,
// identifies with the one address its control.Client owns, as all OSD
// sessions of one librados client share its Messenger's address. The first OSD
// or MDS connection of the client fixes that address (see control.Client);
// State.Address reports it. Close releases this connection only and
// never the address, and a different source IP does not change it. A blocklist
// entry for that exact address therefore refuses requests on every OSD
// connection of the client (Blocklisted), not only on the connection whose
// address a lock record or watch listing showed.
type Connection struct {
	client       *clientRef
	target       Target
	address      ceph.Address
	ctx          context.Context
	cancel       context.CancelFunc
	setupDone    chan struct{}
	closeOnce    sync.Once
	closed       bool // guarded by core.Mu, as are session and setupErr
	session      *messenger.Session
	setupErr     error
	features     uint64
	compression  messenger.Compression // negotiated onwire compression
	globalID     uint64
	watchState   *osdWatchState   // guarded by core.Mu
	backoffState *osdBackoffState // guarded by core.Mu; inactive until writer gate is installed
	generation   uint64
	mapQueue     client.Queue[MapBatch] // guarded by core.Mu
	mapTerminal  error
}

// PeerSupported returns this daemon's full Messenger feature mask from
// SERVER_IDENT. It includes bits outside the negotiated intersection and
// stays fixed for the lifetime of this handle.
func (o *Connection) PeerSupported() uint64 { return o.session.PeerSupported() }

// Open authenticates an OSD service connection using this client's MON-issued
// ticket. ctx governs setup and waiting for a concurrent setup, not the returned
// handle's lifetime. It does not discover an address or calculate placement.
// It offers the features of default CRUSH maps only with
// control.Options.EnableOSDDefaultCrush. Unsupported OSD feature
// requirements fail with ceph.ErrFeatures before object transmission.
// While the MON admits the client, Open retries a refused service
// authorizer with backoff. Bound ctx to limit this wait. If ctx ends
// during retry, the error includes the last refusal.
// Open returns control.ErrOSDDisabled without EnableOSD, ErrConnectionLimit
// when no slot is free, and ErrTargetChanged for a conflicting address.
// Drain unsolicited maps with Connection.NextMap. If unread batches exceed
// the queue limits, the connection fails with ErrMapOverflow.
func Open(ctx context.Context, owner *control.Client, target Target) (*Connection, error) {
	c := refOf(owner)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.core.Ctx.Err() != nil {
		return nil, messenger.ErrClosed
	}
	if !c.options.EnableOSD {
		return nil, control.ErrOSDDisabled
	}
	if !c.options.OSDProfile.Valid() {
		return nil, fmt.Errorf("%w: unknown OSD profile", ceph.ErrFeatures)
	}
	_, address, err := connect.SeedAddress(target.Address)
	if err != nil || target.ID < 0 || !address.Endpoint.IsValid() {
		return nil, errors.New("ceph: OSD target requires a nonnegative ID and numeric v2 address")
	}
	return client.OpenTarget(ctx, c.core, &c.osdConns().conns, target.ID, client.TargetOptions[Connection]{Address: address, Max: c.options.MaxOSDConnections, Changed: ErrTargetChanged, Limit: ErrConnectionLimit,

		Create: func(base context.Context, cancel context.CancelFunc, generation uint64) *Connection {
			return &Connection{client: c, target: target, address: address, ctx: base, cancel: cancel, setupDone: make(chan struct{}), generation: generation}
		},
		State: (*Connection).targetState, Setup: func(ctx context.Context, h *Connection) error { return h.open(ctx) }})
}
func (h *Connection) targetState() client.TargetState {
	return client.TargetState{Address: h.address, Done: h.setupDone, Err: &h.setupErr, Closed: &h.closed, Session: &h.session, Once: &h.closeOnce, Cancel: h.cancel}
}
func (o *Connection) open(ctx context.Context) error {
	c := o.client
	return c.core.ConnectTarget(ctx, o.targetState(), ceph.EntityTypeOSD, func(linked context.Context, authorizer *cephx.Authorizer) (*messenger.Transport, error) {
		return c.core.OpenInstance(linked, connect.DialAddress(o.address), policy.DialOptions{
			Target: o.address, Role: uint8(ceph.EntityTypeOSD), PeerID: policy.PeerID(uint64(o.target.ID)),
			Auth: policy.ServiceAuth{Authorizer: authorizer},
			Profile: policy.Profile{
				OSDCache: c.options.EnableOSDCachePools,
				OSDCrush: c.options.EnableOSDDefaultCrush,
				PG:       c.options.OSDProfile.ReplicatedPG(),
				Reply:    c.options.OSDProfile.ReplyV8(),
				Request:  c.options.OSDProfile.RequestV9(),
			},
		})
	}, func(tr *messenger.Transport, id uint64) (messenger.Config, func(*messenger.Session)) {
		config := c.core.SessionConfig()
		config.NextTransaction = c.nextOSDTransaction
		if o.client.options.OSDProfile.ReplicatedPG() {
			config.BeforeWrite = o.beforeWriteBackoff
		}
		var s *messenger.Session
		config.OnMessage = func(m message.Message) error {
			if m.Type == ceph.OSDMapMessage {
				return o.handleMap(s, m)
			}
			if m.Type == ceph.WatchNotifyMessage {
				return o.handleWatch(s, m)
			}
			if m.Type == ceph.OSDBackoffMessage && o.client.options.OSDProfile.ReplicatedPG() {
				return o.handleBackoff(s, m)
			}
			// Reject every other unsolicited control message.
			return fmt.Errorf("%w: unsupported OSD control message %d", ceph.ErrFeatures, m.Type)
		}
		config.OnClose = func(err error) { o.stopMaps(err); o.stopWatch(err); o.stopBackoffs(err) }
		return config, func(session *messenger.Session) {
			s = session
			o.session, o.features, o.globalID, o.compression = s, tr.Features, id, tr.Compression
			if o.client.options.OSDProfile.ReplicatedPG() {
				b := o.backoffsLocked()
				b.mu.Lock()
				b.gateInstalled = true
				b.mu.Unlock()
			}
		}
	})
}
func (c *clientRef) nextOSDTransaction() (uint64, error) {
	return client.NextTargetTransaction(&c.osdConns().next)
}

// Close ends this shared handle for every holder, fails its session with
// messenger.ErrClosed and waits for setup and transport cleanup. It is idempotent and
// always returns nil.
func (o *Connection) Close() error {
	return client.CloseTarget(o.client.core, o.targetState(), func() { o.client.osdConns().conns.Release(o.target.ID, o) })
}
