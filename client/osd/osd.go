package osd

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ErrConnectionLimit means the client has no free OSD connection slot.
var ErrConnectionLimit = errors.New("ceph: OSD connection limit reached")

// ErrTargetChanged means the same OSD ID is already bound to another target.
var ErrTargetChanged = errors.New("ceph: OSD ID already has a different connection target")

// Target is chosen by the caller's routing layer. ID is the nonnegative OSD
// number, including osd.0. Address is a numeric Messenger v2 IP:port with an
// optional v2: prefix and /nonce suffix. IPv6 is bracketed; zones are unsupported.
// The caller is responsible for obtaining this target from its cluster map.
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
// before control.Dial, plus an Target that the caller selected from its
// own cluster map.
// The client calculates no placement, follows no redirect and resubmits no
// request automatically; replies carry the wire placement and epoch fields
// for the caller's routing layer.
//
// Open returns one shared handle for the same OSD ID and wire address, so
// Close by any holder ends it for all of them. A different address for an
// open OSD ID fails with ErrTargetChanged until the old handle is closed.
// Close releases the MaxOSDConnections slot and waits for cleanup; a request
// whose transmission had started then returns an messenger.OutcomeUnknownError.
// control.Client.Close also ends the handle. A failed handle stays failed and is never
// reconnected, and its requests are never replayed: Close it and call Open
// again for a fresh connection.
//
// Every OSD connection of a client, including one opened again after Close,
// identifies with the client's one address (State.AddressNonce), as all OSD
// sessions of one librados client share its Messenger's address. A blocklist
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
	closed       bool // guarded by client.mu, as are session and setupErr
	session      *messenger.Session
	setupErr     error
	features     uint64
	compression  messenger.Compression // negotiated onwire compression
	globalID     uint64
	watchState   *osdWatchState   // guarded by client.mu
	backoffState *osdBackoffState // guarded by client.mu; inactive until writer gate is installed
	generation   uint64
	mapQueue     []queuedOSDMap // guarded by client.mu
	mapBytes     uint64
	mapTerminal  error
	mapChanged   chan struct{}
}

// Open authenticates an OSD service connection using this client's MON-issued
// ticket. ctx governs setup and waiting for a concurrent setup, not the returned
// handle's lifetime. It does not discover an address, calculate placement, or
// advertise the MON-only CRUSH admission exception. Unsupported OSD feature
// requirements fail with ceph.ErrFeatures before object transmission.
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
	c.core.Mu.Lock()
	if c.core.Closed {
		c.core.Mu.Unlock()
		return nil, messenger.ErrClosed
	}
	if held := c.osdConns().conns.Get(target.ID); held != nil {
		if held.address != address {
			c.core.Mu.Unlock()
			return nil, ErrTargetChanged
		}
		c.core.Mu.Unlock()
		select {
		case <-held.setupDone:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.core.Ctx.Done():
			return nil, messenger.ErrClosed
		}
		c.core.Mu.Lock()
		defer c.core.Mu.Unlock()
		if held.setupErr != nil {
			return nil, held.setupErr
		}
		if c.core.Closed || held.closed {
			return nil, messenger.ErrClosed
		}
		if err := held.session.Err(); err != nil {
			return nil, err
		}
		return held, nil
	}
	if c.osdConns().conns.Len() >= c.options.MaxOSDConnections {
		c.core.Mu.Unlock()
		return nil, ErrConnectionLimit
	}
	generation, ok := c.osdConns().conns.NextGeneration()
	if !ok {
		c.core.Mu.Unlock()
		return nil, errors.New("ceph: OSD connection generations exhausted")
	}
	base, cancel := context.WithCancel(c.core.Ctx)
	o := &Connection{client: c, target: target, address: address, ctx: base, cancel: cancel, setupDone: make(chan struct{}), mapChanged: make(chan struct{}), generation: generation}
	c.osdConns().conns.Put(target.ID, o)
	c.core.WG.Add(1)
	c.core.Mu.Unlock()
	defer c.core.WG.Done()
	operation, stopOperation := context.WithCancel(ctx)
	stop := context.AfterFunc(base, stopOperation)
	defer func() { stop(); stopOperation() }()
	err = o.open(operation)
	c.core.Mu.Lock()
	if err == nil && (c.core.Closed || o.closed) {
		err = messenger.ErrClosed
	}
	o.setupErr = err
	if err != nil {
		c.osdConns().conns.Release(target.ID, o)
	}
	close(o.setupDone)
	s := o.session
	c.core.Mu.Unlock()
	if err != nil {
		cancel()
		if s != nil {
			s.Fail(err)
			s.Wait()
		}
		return nil, c.core.NamedMonitorError(err)
	}
	return o, nil
}

func (o *Connection) open(ctx context.Context) error {
	c := o.client
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := c.core.Monitor(ctx); err != nil {
			return err
		}
		c.core.Mu.Lock()
		auth, changed := c.core.Auth, c.core.Changed
		c.core.Mu.Unlock()
		authorizer, err := auth.Authorizer(ceph.EntityTypeOSD)
		if errors.Is(err, cephx.ErrTicket) {
			c.core.WakeMonitor()
			select {
			case <-changed:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err != nil {
			return err
		}
		linked, release := c.core.LinkedContext(ctx)
		tr, err := c.core.OpenInstance(linked, connect.DialAddress(o.address), policy.DialOptions{
			Target: o.address, Role: uint8(ceph.EntityTypeOSD), PeerID: policy.PeerID(uint64(o.target.ID)),
			Auth:    policy.ServiceAuth{Authorizer: authorizer},
			Profile: policy.Profile{OSDCache: c.options.EnableOSDCachePools, PG: c.options.OSDProfile.ReplicatedPG(), Reply: c.options.OSDProfile.ReplyV8(), Request: c.options.OSDProfile.RequestV9()},
		})
		release()
		if err != nil {
			return err
		}
		if tr.GlobalID != auth.GlobalID {
			_ = tr.Conn.Close()
			return fmt.Errorf("%w: OSD authenticated a different client identity", transport.ErrAuthentication)
		}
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
			// Other routing and backoff instructions remain unsupported.
			return fmt.Errorf("%w: unsupported OSD control message %d", ceph.ErrFeatures, m.Type)
		}
		config.OnClose = func(err error) { o.stopMaps(err); o.stopWatch(err); o.stopBackoffs(err) }
		s = messenger.New(tr, config)
		c.core.Mu.Lock()
		stale := c.core.Closed || o.closed || c.core.AuthErr != nil || c.core.Auth.GlobalID != auth.GlobalID
		if !stale {
			o.session, o.features, o.globalID, o.compression = s, tr.Features, auth.GlobalID, tr.Compression
			if o.client.options.OSDProfile.ReplicatedPG() {
				b := o.backoffsLocked()
				b.mu.Lock()
				b.gateInstalled = true
				b.mu.Unlock()
			}
			stale = !c.core.Attach(s)
		}
		c.core.Mu.Unlock()
		if stale {
			s.Fail(messenger.ErrClosed)
			s.Wait()
			return messenger.ErrClosed
		}
		return nil
	}
}

func (c *clientRef) nextOSDTransaction() (uint64, error) {
	for {
		previous := c.osdConns().next.Load()
		if previous == ^uint64(0) {
			return 0, errors.New("ceph: OSD transaction IDs exhausted")
		}
		if c.osdConns().next.CompareAndSwap(previous, previous+1) {
			return previous + 1, nil
		}
	}
}

// Close ends this shared handle for every holder, fails its session with
// messenger.ErrClosed and waits for setup and transport cleanup. It is idempotent and
// always returns nil.
func (o *Connection) Close() error {
	o.closeOnce.Do(func() {
		c := o.client
		c.core.Mu.Lock()
		o.closed = true
		c.core.Mu.Unlock()
		o.cancel()
		<-o.setupDone
		c.core.Mu.Lock()
		s := o.session
		c.core.Mu.Unlock()
		if s != nil {
			s.Fail(messenger.ErrClosed)
			s.Wait()
		}
		c.core.Mu.Lock()
		c.osdConns().conns.Release(o.target.ID, o)
		c.core.Mu.Unlock()
	})
	return nil
}
