package control

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/payload"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ErrManagerChanged indicates that the active manager changed. A command
// already in flight may still have executed on the previous manager.
var ErrManagerChanged = errors.New("ceph: active manager changed")

// Options configures the client's identity, monitor endpoints, protocol
// profiles and resource limits before Dial establishes any sessions.
type Options struct {
	// Monitors are host:port endpoints, optionally prefixed with v2: and
	// suffixed with /nonce. IPv6 addresses must be bracketed; %zone is unsupported.
	Monitors []string
	// Identity is the CephX client entity name, client.<id>. Every MON, MGR,
	// OSD and MDS session of the client authenticates as this identity.
	Identity string
	// Key is the Identity's secret from ParseKey.
	Key ceph.Key
	// ConnectionMode selects the authenticated Messenger transport for every
	// MON, MGR, OSD and MDS connection, including renewal, recovery and named
	// MON tell sessions. Zero selects messenger.SecureMode. Only this mode is
	// offered to every peer; an unsupported or different selection fails
	// without fallback.
	ConnectionMode messenger.ConnectionMode
	// EnableOSD requests and renews OSD service tickets in addition to MON/MGR
	// credentials. osd.Open requires this explicit opt-in. It does not
	// subscribe to OSDMap or enable placement, routing or automatic object
	// retries.
	EnableOSD bool
	// EnableOSDCachePools negotiates OSD_CACHEPOOL on MON and OSD sessions.
	// It requires EnableOSD and permits the bounded IgnoreCache request flag
	// and the SourceIgnoreOverlay and SourceIgnoreCache fields of
	// osd.CopyFromInput. It adds no cache-tier discovery, routing, promotion
	// or replay policy.
	EnableOSDCachePools bool
	// EnableOSDDefaultCrush lets OSD sessions meet the CRUSH requirements of a
	// cluster with default tunables and straw2 buckets. Without it, those OSDs
	// refuse every session of this client with ceph.ErrFeatures.
	//
	// Setting it states that the caller chooses each target as the stock client
	// does for the current map. That covers straw2 buckets, the local and total
	// retry tunables, chooseleaf_descend_once, chooseleaf_vary_r,
	// chooseleaf_stable and the primary affinity of each OSD. Primary affinity
	// is part of the statement because it shares feature bit 41 with
	// chooseleaf_vary_r, so an OSD cannot refuse a caller that evaluates only
	// one of them. The library computes no placement and cannot check the
	// statement. A request to a wrongly computed target can be dropped without
	// a reply.
	//
	// It requires EnableOSD and a ReplyV8 or RequestV9 OSDProfile, because
	// chooseleaf_stable shares feature bit 58 with the v8 reply encoding. Dial
	// refuses other combinations before network activity. It changes only what
	// OSD sessions offer: MON, MGR and MDS sessions stay as they are, and the
	// OSD does not have to support the added features. A map that requires
	// another missing feature, such as CRUSH_MSR, is still refused.
	EnableOSDDefaultCrush bool
	// EnableFullOSDMapEncoding offers all significant OSDMap features to
	// MONs. Set it when the consumer understands newer pool records and
	// needs pending PG counts, resend epochs or EC shard metadata. The
	// default receives reduced version 14 records. Even with the option,
	// check each map for an older encoding during upgrades. No subscription
	// starts and the OSD I/O profile stays unchanged. The offer includes
	// SERVER_OCTOPUS, so use MonTellTo for daemon-local commands instead
	// of relying on legacy forwarding of a MonCommand.
	EnableFullOSDMapEncoding bool
	// EnableMDSMaps opts MON sessions into the current Tentacle MDSENC map
	// encoding before Dial. It permits explicit raw filesystem/MDS map watches;
	// it requests no MDS service ticket and enables no MDS daemon or CephFS API.
	EnableMDSMaps bool
	// EnableMDS requests and renews MDS service tickets for explicitly targeted
	// raw MDS command connections. It is independent of EnableMDSMaps/EnableOSD
	// and opens no CephFS session or filesystem discovery workflow.
	EnableMDS bool
	// EnableCephFS selects the CephFS client profile for every MDS connection
	// (requires EnableMDS): the CephFS Messenger features and client feature
	// set required by metadata requests, capability/lease/snapshot/quota
	// pushes and their answers. An MDS lacking a required Messenger feature is
	// refused during the handshake, without falling back to older encodings.
	// MDS connections become lossless: a transport fault resumes the same
	// Messenger session at the same address and retransmits unacknowledged
	// frames; RESET, an identity change or an exhausted 30 s episode makes the
	// session Lost. As for every client, all MDS and OSD connections share
	// one address (Client, State.Address), so an MDS eviction blocklist
	// also fences the client's OSD I/O. Selecting a new MDS incarnation,
	// request replay and cap
	// flush resubmission happen only through explicit calls. Path walking,
	// inode/dentry/capability caches, lease expiry, snapshot realm trees,
	// writeback ordering, file locks, delegated inode allocation, async
	// operations and file data layout remain the consumer's. Without it, MDS
	// connections stay command/session-only.
	EnableCephFS bool
	// EnableCephFSCharmap (requires EnableCephFS) also declares the CephFS
	// client feature CHARMAP (bit 22) in every REQUEST_OPEN, so the MDS lets
	// the session add entries to a directory that has a charmap (create,
	// mkdir, symlink, link and rename destinations answer -EPERM without the
	// bit; the pinned MDS does not check it for MKNOD) and admits it to a
	// filesystem that requires the feature. The MDS neither checks nor
	// transforms names, MKNOD's included. Setting this
	// states that the caller treats every name it sends into such a
	// directory as the stock client does (Client::_wrap_name at the pinned
	// tag): it reads the directory's charmap (mds.DecodeOptionalMetadata of an
	// InodeStat), refuses a name that is not valid in its
	// encoding, applies its normalization and, when it is case-insensitive,
	// case folding, sends the result as the path component and the original
	// spelling as mds.Request.AlternateName, and uses the transformed name
	// wherever the name travels again (lookups, mds.CapReconnect paths). Native
	// clients list the alternate name of a case-insensitive directory's entry
	// as its name. The library validates, normalizes and folds nothing; a
	// directory's charmap is inherited by a new subdirectory. A new MDS
	// incarnation keeps the declaration from its session map: reconnect sends
	// no feature bits. Dial checks only that the minimum MON release is at
	// least Squid. Check ceph.CephFSFeatureCharmap in each MDS session's
	// OPEN SupportedFeatures before relying on CHARMAP during an upgrade.
	EnableCephFSCharmap bool
	// EnableMgrService permits mgrservice.Open: an explicit service-daemon
	// registration on a dedicated MGR connection (MMgrOpen/Update/Report/Close).
	// It adds no Messenger feature bit and changes no MON/MGR command behavior;
	// see mgrservice.Service for the lifecycle and its limits.
	EnableMgrService bool
	// MaxMDSConnections bounds cached MDS handles and concurrent setups.
	// Defaults to 16; valid values are 1 through 1024. Close releases a slot.
	MaxMDSConnections int
	// OSDProfile selects the fixed OSD wire contract before MON admission.
	// Replicated profiles require EnableOSD and caller-supplied actual PG
	// metadata. ReplyV8 profiles require the fixed v8 reply encoding; RequestV9
	// additionally sends only the canonical empty OTEL context.
	OSDProfile OSDProfile
	// MaxOSDConnections bounds OSD connections and concurrent setups held by
	// this client. Defaults to 16; valid values are 1 through 1024. Close a
	// osd.Connection to release its slot. It is independent of
	// MaxInFlight.
	MaxOSDConnections int
	// MaxBufferedOSDMapBytes bounds each OSD connection's unread map queue.
	// Defaults to MaxFrameSize; valid values are 1 KiB through 1 GiB. The
	// queue also permits at most 64 batches. Overflow fails that OSD session
	// instead of dropping incremental maps needed by the caller's map layer.
	// An empty queue accepts one admitted batch even if its estimated
	// charge exceeds the budget. Drain it before another batch arrives.
	MaxBufferedOSDMapBytes uint32
	// Hostname is sent unchanged in every MON subscription and effective-config
	// request for this client's lifetime. Empty is the default. The client does
	// not look up, normalize or shorten an operating-system hostname.
	Hostname string
	// ExpectedFSID pins the cluster UUID. When zero, the first authenticated
	// MonMap establishes the FSID used to validate all later maps.
	ExpectedFSID ceph.FSID
	// ConnectTimeout bounds each endpoint's setup, additional bootstrap
	// retries after transient connection errors, and retired MON draining.
	// The default is ten seconds. MON targets are tried sequentially. Only
	// explicit refusal by every target invalidates live sessions on renewal.
	ConnectTimeout time.Duration
	// KeepaliveInterval controls Messenger probes, independently of TCP
	// keepalive. Defaults to 15 seconds.
	KeepaliveInterval time.Duration
	// KeepaliveTimeout bounds silence on an established connection. Defaults
	// to 45 seconds and must exceed KeepaliveInterval. Any complete valid
	// frame counts as activity; request contexts do not reset this timeout.
	KeepaliveTimeout time.Duration
	// MaxFrameSize bounds the sum of logical segment lengths per Messenger
	// frame. Defaults to 16 MiB; accepted values range from 1 KiB to 1 GiB.
	// It also applies during setup and to unsolicited maps and streams, so a
	// bound below a server's bootstrap frame can prevent admission.
	MaxFrameSize uint32
	// MaxInFlight bounds concurrent command calls and private MON operations,
	// including ping and raw map requests. Queued requests count toward it.
	// Defaults to 64, with a maximum of 1024. Waiting for a slot respects the
	// operation's context.
	MaxInFlight int
	// MaxInFlightBytes optionally limits aggregate admitted input bytes across
	// this client and its connections. Zero disables byte admission. Charges
	// cover command JSON and Input, the encoded OSD object operation data
	// segment and MDS Submit and ResubmitForwarded Data. Each counts once,
	// including while queued, writing or retained for transport resumption.
	// The operation holds its share until return or metadata resolution.
	// A canceled Wait does not resolve a metadata request.
	//
	// An input larger than the budget fails with messenger.ErrLimitExceeded.
	// Other inputs wait under their context before taking a MaxInFlight slot.
	// Admission is unordered. Smaller inputs can repeatedly pass a larger one.
	// MaxFrameSize independently limits individual frames. Headers, other
	// metadata, recovery and control traffic, watch queues, transport scratch,
	// replies and caller-held results or replay handles are excluded. This
	// limit does not bound total heap usage or RSS.
	MaxInFlightBytes uint64
	// DialContext defaults to net.Dialer.DialContext. Custom implementations
	// must honor context cancellation; useful for proxies and in-process tests.
	// For hostname monitor seeds, RemoteAddr must identify the resolved Ceph
	// peer as a *net.TCPAddr or provide a numeric IP:port through String().
	DialContext func(context.Context, string, string) (net.Conn, error)
}

type commandOperation uint8

const (
	monitorCommand commandOperation = iota
	managerCommand
	monitorTell
	managerTell
)

// MonCommand sends a raw command to the currently admitted MON. ctx governs
// the full local wait, including the MaxInFlight slot. A command not yet
// admitted when its MON session is retired is sent on the recovered session.
// Once transmission starts, cancellation, session loss or Close returns an
// messenger.OutcomeUnknownError and the command is never sent again. A negative server
// code returns *CommandError with the preserved Result. The wire message is
// MMonCommand (type 50), answered by type 51.
func (c *Client) MonCommand(ctx context.Context, command ceph.Command) (ceph.Result, error) {
	return c.command(ctx, command, monitorCommand, "")
}

// MgrCommand sends a raw MGR module command to the active MGR, waiting under
// ctx for an available MGR in the MgrMap and opening its session on demand.
// An available MGR without an msgr2 endpoint returns ceph/mgr.ErrNoMsgr2Address.
// Uncertainty, replay and server-code handling follow MonCommand; an active
// MGR change after transmission starts reports ErrManagerChanged as the Cause
// of a messenger.OutcomeUnknownError. While the MON admits the client and the
// active MGR refuses its authorizer at every address, the authorizer is
// presented again with backoff until ctx ends, as a stock client's messenger
// does; any other setup failure is returned at once. Nothing is written before
// setup succeeds, and ctx's end is returned joined with the last refusal. The
// wire message is MMgrCommand (type 0x709), answered by type 0x70a.
func (c *Client) MgrCommand(ctx context.Context, command ceph.Command) (ceph.Result, error) {
	return c.command(ctx, command, managerCommand, "")
}

// MonTell sends a daemon-local command to the currently admitted MON. Its
// target can change after recovery or ticket renewal. It does not select a
// monitor by name, send to a quorum, or replay an uncertain command.
// The server requires MON read, write and execute capabilities for tell.
// The wire message is MCommand (type 97), answered by type 98.
func (c *Client) MonTell(ctx context.Context, command ceph.Command) (ceph.Result, error) {
	return c.command(ctx, command, monitorTell, "")
}

// MgrTell sends a daemon-local command to the current active MGR. An available
// MGR without an msgr2 endpoint returns ceph/mgr.ErrNoMsgr2Address. These commands
// use the daemon's admin command schema, distinct from MGR module commands, and
// require the server's allow-all MGR capability. Context cancellation ends the
// local wait; an uncertain command is never replayed after recovery. The wire
// message is MCommand (type 97), answered by type 98.
func (c *Client) MgrTell(ctx context.Context, command ceph.Command) (ceph.Result, error) {
	return c.command(ctx, command, managerTell, "")
}

func (c *Client) command(ctx context.Context, raw ceph.Command, operation commandOperation, managerName string) (ceph.Result, error) {
	mgr := operation == managerCommand || operation == managerTell
	tell := operation == monitorTell || operation == managerTell
	var result ceph.Result
	lease, err := c.reserveCommand(ctx, raw)
	if err != nil {
		return result, err
	}
	defer lease.Release()
	if err := c.core.AcquireCall(ctx, nil); err != nil {
		return result, err
	}
	defer c.core.ReleaseCall()
	jsonCommand := string(raw.JSON)
	input := append([]byte(nil), raw.Input...)
	var s *messenger.Session
	c.core.Mu.Lock()
	fsid := c.core.FSID
	c.core.Mu.Unlock()
	var request message.Message
	if tell {
		// A zero FSID makes MGR interpret MCommand as a legacy module command.
		// Never substitute that different route for daemon-local tell.
		if fsid == [16]byte{} {
			return result, errors.New("ceph: tell requires an authenticated cluster FSID")
		}
		request = command.TellCommand(fsid, []string{jsonCommand}, input)
	} else {
		if mgr {
			request = command.MgrCommand(fsid, []string{jsonCommand}, input)
		} else {
			request = command.MonCommand(fsid, []string{jsonCommand}, input)
		}
	}
	var reply message.Message
	var binding *client.ManagerBinding
	if managerName != "" {
		binding, err = c.namedManagerBinding(ctx, managerName)
		if err != nil {
			return result, err
		}
	}
	if !mgr {
		s, reply, err = c.core.CallMonitor(lease.Context(ctx), request)
	} else {
		for {
			s, err = c.core.ManagerFor(ctx, binding)
			if err != nil {
				return result, err
			}
			reply, err = s.Call(lease.Context(ctx), request)
			var unknown *messenger.OutcomeUnknownError
			if binding == nil && errors.Is(err, messenger.ErrRetired) && !errors.As(err, &unknown) {
				// Retirement rejected this call before admission. Resolve the
				// new session; never resend a call whose transmission started.
				continue
			}
			break
		}
	}
	if err != nil {
		if binding != nil && errors.Is(err, ErrManagerChanged) {
			var unknown *messenger.OutcomeUnknownError
			if errors.As(err, &unknown) {
				return result, &messenger.OutcomeUnknownError{Cause: errors.Join(unknown.Cause, ErrManagerTargetChanged)}
			}
			return result, errors.Join(err, ErrManagerTargetChanged)
		}
		return result, err
	}
	return c.commandResult(s, reply)
}
func (c *Client) commandResult(s *messenger.Session, reply message.Message) (ceph.Result, error) {
	result, err := command.CommandReply(reply, c.options.MaxFrameSize)
	if err != nil {
		s.Fail(err)
		return result, &messenger.OutcomeUnknownError{Cause: err}
	}
	if result.Code < 0 {
		return result, &ceph.CommandError{Code: result.Code, Message: result.Message}
	}
	return result, nil
}

func (c *Client) reserveCommand(ctx context.Context, raw ceph.Command) (*payload.Lease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.core.Ctx.Err() != nil {
		return nil, messenger.ErrClosed
	}
	if !command.FitsCommand(raw, c.options.MaxFrameSize) {
		return nil, fmt.Errorf("ceph: command exceeds frame limit: %w", messenger.ErrLimitExceeded)
	}
	if _, err := command.TargetObject(raw.JSON); err != nil {
		return nil, err
	}
	return c.core.Reserve(ctx, nil, uint64(len(raw.JSON))+uint64(len(raw.Input)))
}
