package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

var ErrOSDDisabled = errors.New("ceph: OSD communication requires EnableOSD")
var ErrOSDConnectionLimit = errors.New("ceph: OSD connection limit reached")
var ErrOSDTargetChanged = errors.New("ceph: OSD ID already has a different connection target")
var ErrUnsupportedFeatures = transport.ErrFeatures

// OSDTarget is chosen by the caller's routing layer. ID is the nonnegative OSD
// number, including osd.0. Address is a numeric Messenger v2 IP:port with an
// optional v2: prefix and /nonce suffix. IPv6 is bracketed; zones are unsupported.
// The caller is responsible for obtaining this target from its cluster map.
type OSDTarget struct {
	ID      int32
	Address string
}

// Compression reports the negotiated msgr2.1 onwire method on this OSD
// connection: "" (none), "snappy" or "zstd".
func (o *OSDConnection) Compression() string {
	o.client.core.Mu.Lock()
	defer o.client.core.Mu.Unlock()
	return connect.CompressionName(o.compression)
}

// OSDConnection is a client-owned, explicitly targeted lossy Messenger session
// to one OSD. OpenOSD creates it and requires Options.EnableOSD before
// Dial, plus an OSDTarget that the caller selected from its own cluster map.
// The client calculates no placement, follows no redirect and resubmits no
// request automatically; replies carry the wire placement and epoch fields
// for the caller's routing layer.
//
// OpenOSD returns one shared handle for the same OSD ID and wire address, so
// Close by any holder ends it for all of them. A different address for an
// open OSD ID fails with ErrOSDTargetChanged until the old handle is closed.
// Close releases the MaxOSDConnections slot and waits for cleanup; a request
// whose transmission had started then returns an messenger.OutcomeUnknownError.
// Client.Close also ends the handle. A failed handle stays failed and is never
// reconnected, and its requests are never replayed: Close it and call OpenOSD
// again for a fresh connection.
//
// Every OSD connection of a client, including one opened again after Close,
// identifies with the client's one address (State.AddressNonce), as all OSD
// sessions of one librados client share its Messenger's address. A blocklist
// entry for that exact address therefore refuses requests on every OSD
// connection of the client (OSDBlocklisted), not only on the connection whose
// address a lock record or watch listing showed.
type OSDConnection struct {
	client       *clientRef
	target       OSDTarget
	address      ceph.Address
	ctx          context.Context
	cancel       context.CancelFunc
	setupDone    chan struct{}
	closeOnce    sync.Once
	closed       bool // guarded by client.mu, as are session and setupErr
	session      *messenger.Session
	setupErr     error
	features     uint64
	compression  transport.CompressionAlgorithm // negotiated onwire compression
	globalID     uint64
	watchState   *osdWatchState   // guarded by client.mu
	backoffState *osdBackoffState // guarded by client.mu; inactive until writer gate is installed
	generation   uint64
	mapQueue     []queuedOSDMap // guarded by client.mu
	mapBytes     uint64
	mapTerminal  error
	mapChanged   chan struct{}
}

// OpenOSD authenticates an OSD service connection using this client's MON-issued
// ticket. ctx governs setup and waiting for a concurrent setup, not the returned
// handle's lifetime. It does not discover an address, calculate placement, or
// advertise the MON-only CRUSH admission exception. Unsupported OSD feature
// requirements fail with ErrUnsupportedFeatures before object transmission.
func OpenOSD(ctx context.Context, owner *Client, target OSDTarget) (*OSDConnection, error) {
	c := refOf(owner)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.core.Ctx.Err() != nil {
		return nil, messenger.ErrClosed
	}
	if !c.options.EnableOSD {
		return nil, ErrOSDDisabled
	}
	if !c.options.OSDProfile.valid() {
		return nil, fmt.Errorf("%w: unknown OSD profile", ErrUnsupportedFeatures)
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
			return nil, ErrOSDTargetChanged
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
		return nil, ErrOSDConnectionLimit
	}
	generation, ok := c.osdConns().conns.NextGeneration()
	if !ok {
		c.core.Mu.Unlock()
		return nil, errors.New("ceph: OSD connection generations exhausted")
	}
	base, cancel := context.WithCancel(c.core.Ctx)
	o := &OSDConnection{client: c, target: target, address: address, ctx: base, cancel: cancel, setupDone: make(chan struct{}), mapChanged: make(chan struct{}), generation: generation}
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

func (o *OSDConnection) open(ctx context.Context) error {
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
		tr, err := c.core.OpenInstance(linked, connect.DialAddress(o.address), o.address, 4, uint64(o.target.ID), policy.ServiceAuth{Authorizer: authorizer, OSDCachePools: c.options.EnableOSDCachePools, ReplicatedPGV8: o.client.options.OSDProfile.replicatedPG(), ReplicatedPGReplyV8: o.client.options.OSDProfile.replyV8(), ReplicatedPGRequestV9: o.client.options.OSDProfile.requestV9()})
		release()
		if err != nil {
			return err
		}
		if tr.GlobalID != auth.GlobalID {
			tr.Conn.Close()
			return fmt.Errorf("%w: OSD authenticated a different client identity", transport.ErrAuthentication)
		}
		config := c.core.SessionConfig()
		config.NextTransaction = c.nextOSDTransaction
		if o.client.options.OSDProfile.replicatedPG() {
			config.BeforeWrite = o.beforeWriteBackoff
		}
		var s *messenger.Session
		s = messenger.New(tr, config, func(m message.Message) error {
			if m.Type == ceph.OSDMapMessage {
				return o.handleMap(s, m)
			}
			if m.Type == ceph.WatchNotifyMessage {
				return o.handleWatch(s, m)
			}
			if m.Type == ceph.OSDBackoffMessage && o.client.options.OSDProfile.replicatedPG() {
				return o.handleBackoff(s, m)
			}
			// Other routing and backoff instructions remain unsupported.
			return fmt.Errorf("%w: unsupported OSD control message %d", transport.ErrFeatures, m.Type)
		}, func(err error) { o.stopMaps(err); o.stopWatch(err); o.stopBackoffs(err) })
		c.core.Mu.Lock()
		stale := c.core.Closed || o.closed || c.core.AuthErr != nil || c.core.Auth.GlobalID != auth.GlobalID
		if !stale {
			o.session, o.features, o.globalID, o.compression = s, tr.Features, auth.GlobalID, tr.Compression
			if o.client.options.OSDProfile.replicatedPG() {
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
func (o *OSDConnection) Close() error {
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
