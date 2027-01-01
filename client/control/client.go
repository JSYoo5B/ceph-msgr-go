package control

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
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
// create_client_messenger at the pinned tag). Every OSD and MDS connection
// presents one address, ip:0/nonce, whatever source IP it has:
//
//   - Dial samples the random nonzero nonce, State.AddressNonce.
//   - The first new OSD or MDS connection to get through authentication, a
//     standby command's included, supplies the IP that its daemon sees. The
//     address is fixed before it is sent to that daemon, so it stays even if
//     the attempt then fails, and of concurrent first connections one decides
//     for all. If the daemon reports no IP, that attempt fails and a later one
//     decides. State.Address reports the address from then on.
//
// The address then stays until Close, across reopened OSD handles, MDS
// reconnects and Messenger resume, and over paths with another source IP or
// address family. A client whose exact address was blocklisted therefore
// stays fenced on every OSD and MDS connection; only a new Client has a new
// identity. Entries for a whole IP or a range also match by this one address,
// not by the source IP of a connection. librados learns its address from its
// first MON connection instead (src/msg/async/AsyncMessenger.cc
// learned_addr); here MON and MGR connections keep an address each. Every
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
	client.SetAccessor(func(c *Client) (*client.Core, *Options) { return c.core, &c.options })
}

// Dial establishes and authenticates a MON connection and verifies a MonMap
// whose minimum monitor release is Quincy (17) or later. ctx governs
// setup only: canceling it after Dial returns does not affect the client.
// Close owns the returned client's lifetime. Until then the client recovers
// MON sessions and renews tickets in the background. On error no connection
// or worker remains.
func Dial(ctx context.Context, options Options) (_ *Client, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := normalizeOptions(&options); err != nil {
		return nil, err
	}
	auth, err := clientAuth(options)
	if err != nil {
		return nil, err
	}
	c := &Client{options: options}
	c.core, err = client.New(client.Config{
		Monitors: options.Monitors, Identity: options.Identity, Key: options.Key, Hostname: options.Hostname,
		ConnectTimeout: options.ConnectTimeout, KeepaliveInterval: options.KeepaliveInterval, KeepaliveTimeout: options.KeepaliveTimeout,
		MaxInFlightBytes: options.MaxInFlightBytes,
		MaxFrameSize:     options.MaxFrameSize, Mode: connect.Mode(options.ConnectionMode), DialContext: options.DialContext,
		MonProfile:     policy.Profile{MonFullOSDMap: options.EnableFullOSDMapEncoding, MonMaps: options.EnableMDSMaps, MonCache: options.EnableOSDCachePools},
		ManagerChanged: ErrManagerChanged, ManagerTargetChanged: ErrManagerTargetChanged, MonitorTargetChanged: ErrMonitorTargetChanged,
		EnableMgrService: options.EnableMgrService,
	}, auth, options.MaxInFlight)
	if err != nil {
		return nil, err
	}
	// Dial owns the core until every admission check succeeds.
	defer func() {
		if err != nil {
			c.core.Close()
		}
	}()
	c.core.FSID = options.ExpectedFSID
	if err = c.core.Start(ctx); err != nil {
		return nil, err
	}
	if (options.OSDProfile.RequestV9() || options.EnableCephFSCharmap) && c.Snapshot().Monitor.MinimumRelease < ceph.ReleaseSquid {
		if options.OSDProfile.RequestV9() {
			return nil, fmt.Errorf("%w: OSD request v9 requires Squid or later", ceph.ErrRelease)
		}
		return nil, fmt.Errorf("%w: CephFS CHARMAP requires a minimum MON release of Squid or later", ceph.ErrRelease)
	}
	return c, nil
}

func normalizeOptions(options *Options) error {
	if err := validateOSDProfile(*options); err != nil {
		return err
	}
	if connect.Mode(options.ConnectionMode) == 0 {
		return errors.New("ceph: invalid connection mode")
	}
	if len(options.Monitors) == 0 {
		return errors.New("ceph: at least one monitor is required")
	}
	options.Monitors = append([]string(nil), options.Monitors...)
	for _, seed := range options.Monitors {
		if _, _, err := connect.SeedAddress(seed); err != nil {
			return err
		}
	}
	if options.ConnectTimeout == 0 {
		options.ConnectTimeout = 10 * time.Second
	}
	if options.ConnectTimeout < 0 {
		return errors.New("ceph: negative connect timeout")
	}
	if options.KeepaliveInterval == 0 {
		options.KeepaliveInterval = 15 * time.Second
	}
	if options.KeepaliveTimeout == 0 {
		options.KeepaliveTimeout = 45 * time.Second
	}
	if options.KeepaliveInterval < 0 || options.KeepaliveTimeout <= options.KeepaliveInterval {
		return errors.New("ceph: keepalive timeout must exceed a positive interval")
	}
	if options.MaxFrameSize == 0 {
		options.MaxFrameSize = wire.DefaultLimit
	}
	if options.MaxFrameSize < 1024 || options.MaxFrameSize > 1<<30 {
		return errors.New("ceph: frame limit must be between 1 KiB and 1 GiB")
	}
	if options.MaxInFlight == 0 {
		const defaultMaxInFlight = 64
		options.MaxInFlight = defaultMaxInFlight
	}
	if options.MaxInFlight < 1 || options.MaxInFlight > 1024 {
		return errors.New("ceph: MaxInFlight must be between 1 and 1024")
	}
	if options.EnableCephFS && !options.EnableMDS {
		return errors.New("ceph: EnableCephFS requires EnableMDS")
	}
	if options.EnableCephFSCharmap && !options.EnableCephFS {
		return errors.New("ceph: EnableCephFSCharmap requires EnableCephFS")
	}
	if options.MaxMDSConnections == 0 {
		options.MaxMDSConnections = 16
	}
	if options.MaxMDSConnections < 1 || options.MaxMDSConnections > 1024 {
		return errors.New("ceph: MaxMDSConnections must be between 1 and 1024")
	}
	if options.MaxOSDConnections == 0 {
		options.MaxOSDConnections = 16
	}
	if options.MaxOSDConnections < 1 || options.MaxOSDConnections > 1024 {
		return errors.New("ceph: MaxOSDConnections must be between 1 and 1024")
	}
	if options.MaxBufferedOSDMapBytes == 0 {
		options.MaxBufferedOSDMapBytes = options.MaxFrameSize
	}
	if options.MaxBufferedOSDMapBytes < 1024 || options.MaxBufferedOSDMapBytes > 1<<30 {
		return errors.New("ceph: OSD map buffer limit must be between 1 KiB and 1 GiB")
	}
	if options.DialContext == nil {
		dialer := &net.Dialer{Timeout: options.ConnectTimeout}
		options.DialContext = dialer.DialContext
	}
	return nil
}

func clientAuth(options Options) (*cephx.Client, error) {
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
	largest, err := mon.SubscribeItems(mon.ControlItems(cephmon.SubscribeItem{What: "servicemap"}), "", 0)
	if err != nil {
		return nil, err
	}
	requestBytes := max(largest.FrameSize(), mon.GetConfig(auth.Name, "").FrameSize())
	if uint64(len(options.Hostname))+requestBytes > uint64(options.MaxFrameSize) {
		return nil, fmt.Errorf("ceph: hostname requests exceed frame limit: %w", wire.ErrLimit)
	}
	return auth, nil
}

// Close is idempotent and waits for all connection workers to exit. It fails
// every MON, MGR, OSD and MDS session with messenger.ErrClosed, so a call whose
// transmission had started returns a messenger.OutcomeUnknownError; Close does not
// wait for or cancel remote execution. Active watches drain their accepted
// data and then report messenger.ErrClosed, unless an earlier terminal cause already
// ended them, and owned handles become unusable. Later calls return messenger.ErrClosed.
func (c *Client) Close() error {
	c.core.Close()
	return nil
}
