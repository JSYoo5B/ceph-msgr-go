package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Client is one authenticated client identity's connection to a Ceph cluster.
// It holds the MON session admitted by Dial, which it keeps current across
// MON failover and ticket renewal, the active MGR session opened on demand,
// and every OSD, MDS, MGR service and watch handle opened from it. Its methods
// are safe for concurrent use.
//
// A method's context bounds that call, or for a Watch method that watch,
// never the client. Recovery never re-executes a command or request whose
// transmission started; see messenger.OutcomeUnknownError. The client lives until
// Close, which the caller must call to release its connections and workers.
//
// A Client is one address identity, as one librados client is one Messenger
// (src/librados/RadosClient.cc connect, src/msg/Messenger.cc
// create_client_messenger at the pinned tag): Dial samples one random nonzero
// address nonce, State.AddressNonce, which every OSD and MDS connection
// presents until Close. Reopened OSD handles, MDS reconnects and Messenger
// resume keep it, and it is never sampled again, so a client whose exact
// address was blocklisted stays fenced on every OSD and MDS connection; only
// a new Client has a new identity. An entry for the whole IP, or a source IP
// that differs between connections, is outside what the nonce selects. Every
// fresh identification and every Messenger resume attempt of the Client takes
// the next value of one global sequence, raised above a peer's
// SESSION_RETRY_GLOBAL value, so a daemon that still holds an earlier
// connection of the Client never drops a later one as stale.
type Client struct {
	options Options
	// core is the MON/MGR client core; packages of this module reach it
	// through client.Of. Lower connection kinds keep their state in kinds
	// registered on it, never in fields of Client.
	core          *client.Core
	versionHandle atomic.Uint64
}

func init() {
	client.SetAccessor(func(c *Client) *client.Core { return c.core })
}

// Dial establishes and authenticates a MON connection and verifies a MonMap
// whose configured minimum monitor release is Tentacle or later. ctx governs
// setup only: canceling it after Dial returns does not affect the client.
// Close owns the returned client's lifetime. Until then the client recovers
// MON sessions and renews tickets in the background. On error no connection
// or worker remains.
func Dial(ctx context.Context, options Options) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateOSDProfile(options); err != nil {
		return nil, err
	}
	if connect.Mode(options.ConnectionMode) == 0 {
		return nil, errors.New("ceph: invalid connection mode")
	}
	if len(options.Monitors) == 0 {
		return nil, errors.New("ceph: at least one monitor is required")
	}
	options.Monitors = append([]string(nil), options.Monitors...)
	for _, seed := range options.Monitors {
		if _, _, err := connect.SeedAddress(seed); err != nil {
			return nil, err
		}
	}
	if options.ConnectTimeout == 0 {
		options.ConnectTimeout = 10 * time.Second
	}
	if options.ConnectTimeout < 0 {
		return nil, errors.New("ceph: negative connect timeout")
	}
	if options.KeepaliveInterval == 0 {
		options.KeepaliveInterval = 15 * time.Second
	}
	if options.KeepaliveTimeout == 0 {
		options.KeepaliveTimeout = 45 * time.Second
	}
	if options.KeepaliveInterval < 0 || options.KeepaliveTimeout <= options.KeepaliveInterval {
		return nil, errors.New("ceph: keepalive timeout must exceed a positive interval")
	}
	if options.MaxFrameSize == 0 {
		options.MaxFrameSize = wire.DefaultLimit
	}
	if options.MaxFrameSize < 1024 || options.MaxFrameSize > 1<<30 {
		return nil, errors.New("ceph: frame limit must be between 1 KiB and 1 GiB")
	}
	if options.MaxInFlight == 0 {
		options.MaxInFlight = 64
	}
	if options.MaxInFlight < 1 || options.MaxInFlight > 1024 {
		return nil, errors.New("ceph: MaxInFlight must be between 1 and 1024")
	}
	if options.EnableCephFS && !options.EnableMDS {
		return nil, errors.New("ceph: EnableCephFS requires EnableMDS")
	}
	if options.EnableCephFSCharmap && !options.EnableCephFS {
		return nil, errors.New("ceph: EnableCephFSCharmap requires EnableCephFS")
	}
	if options.MaxMDSConnections == 0 {
		options.MaxMDSConnections = 16
	}
	if options.MaxMDSConnections < 1 || options.MaxMDSConnections > 1024 {
		return nil, errors.New("ceph: MaxMDSConnections must be between 1 and 1024")
	}
	if options.MaxOSDConnections == 0 {
		options.MaxOSDConnections = 16
	}
	if options.MaxOSDConnections < 1 || options.MaxOSDConnections > 1024 {
		return nil, errors.New("ceph: MaxOSDConnections must be between 1 and 1024")
	}
	if options.MaxBufferedOSDMapBytes == 0 {
		options.MaxBufferedOSDMapBytes = options.MaxFrameSize
	}
	if options.MaxBufferedOSDMapBytes < 1024 || options.MaxBufferedOSDMapBytes > 1<<30 {
		return nil, errors.New("ceph: OSD map buffer limit must be between 1 KiB and 1 GiB")
	}
	if options.DialContext == nil {
		dialer := &net.Dialer{Timeout: options.ConnectTimeout}
		options.DialContext = dialer.DialContext
	}
	var services uint32
	if options.EnableOSD || options.EnableMDS {
		services = ceph.EntityTypeAuth | ceph.EntityTypeMgr
	}
	if options.EnableOSD {
		services |= ceph.EntityTypeOSD
	}
	if options.EnableMDS {
		services |= ceph.EntityTypeMDS
	}
	auth, err := cephx.NewClient(options.Identity, cephx.FromKey(options.Key), services)
	if err != nil {
		return nil, err
	}
	// Account for the largest subscription and the identity-bearing MGetConfig
	// before copying hostname into a frame. Both include the Messenger header.
	requestBytes := max(uint64(109), 57+uint64(len(strings.TrimPrefix(auth.Name, "client."))))
	if uint64(len(options.Hostname))+requestBytes > uint64(options.MaxFrameSize) {
		return nil, fmt.Errorf("ceph: hostname requests exceed frame limit: %w", wire.ErrLimit)
	}
	c := &Client{options: options}
	c.core, err = client.New(client.Config{
		Monitors: options.Monitors, Identity: options.Identity, Key: options.Key, Hostname: options.Hostname,
		ConnectTimeout: options.ConnectTimeout, KeepaliveInterval: options.KeepaliveInterval, KeepaliveTimeout: options.KeepaliveTimeout,
		MaxFrameSize: options.MaxFrameSize, Mode: connect.Mode(options.ConnectionMode), DialContext: options.DialContext,
		MonAuth:        c.monAuthenticator,
		ManagerChanged: ErrManagerChanged, ManagerTargetChanged: ErrManagerTargetChanged, MonitorTargetChanged: ErrMonitorTargetChanged,
		EnableMgrService: options.EnableMgrService,
	}, auth, options.MaxInFlight)
	if err != nil {
		return nil, err
	}
	if options.ExpectedFSID != "" {
		c.core.FSID, err = ceph.ParseFSID(options.ExpectedFSID)
		if err != nil {
			c.core.Cancel()
			return nil, err
		}
	}
	if err = c.core.Start(ctx); err != nil {
		return nil, err
	}
	return c, nil
}

// monAuthenticator returns the authenticator of every MON handshake of this
// client: auth, with the MON admission features its options select.
func (c *Client) monAuthenticator(auth *cephx.Client) messenger.Authenticator {
	return policy.MonAuth{Client: auth, MDSMaps: c.options.EnableMDSMaps, OSDCachePools: c.options.EnableOSDCachePools, ReplicatedPGV8: c.options.EnableOSD && c.options.OSDProfile.replicatedPG()}
}

func (c *Client) openFreshMDS(ctx context.Context, address ceph.Address, rank int32, auth messenger.Authenticator) (*messenger.Transport, error) {
	conn, address, err := c.core.DialPeer(ctx, connect.DialAddress(address), address)
	if err != nil {
		return nil, err
	}
	// A fresh MDS transport identifies as the client's one instance, like
	// every OSD transport (client.Core.OpenInstance). Only this explicit MDS
	// entry selects fresh stateful admission; ordinary sessions stay lossy.
	if c.options.EnableCephFS {
		return policy.HandshakeFreshCephFS(ctx, conn, address, rank, auth, connect.Mode(c.options.ConnectionMode), c.options.MaxFrameSize, c.options.ConnectTimeout, c.core.Instance)
	}
	return policy.HandshakeFreshMDS(ctx, conn, address, rank, auth, connect.Mode(c.options.ConnectionMode), c.options.MaxFrameSize, c.options.ConnectTimeout, c.core.Instance)
}

// resumeCephFS dials the same MDS address and resumes a stateful CephFS
// Messenger session with SESSION_RECONNECT.
func (c *Client) resumeCephFS(ctx context.Context, address ceph.Address, rank int32, auth messenger.Authenticator, state messenger.ResumeState) (*messenger.Transport, error) {
	conn, err := c.core.Config.DialContext(ctx, "tcp", connect.DialAddress(address))
	if err != nil {
		return nil, err
	}
	return policy.HandshakeResumeCephFS(ctx, conn, address, rank, auth, connect.Mode(c.options.ConnectionMode), c.options.MaxFrameSize, c.options.ConnectTimeout, state)
}

// Close is idempotent and waits for all connection workers to exit. It fails
// every MON, MGR, OSD and MDS session with messenger.ErrClosed, so a call whose
// transmission had started returns an messenger.OutcomeUnknownError; Close does not
// wait for or cancel remote execution. Active watches drain their accepted
// data and then report messenger.ErrClosed, unless an earlier terminal cause already
// ended them, and owned handles become unusable. Later calls return messenger.ErrClosed.
func (c *Client) Close() error {
	c.core.Close()
	return nil
}
