// Package cephmsgr provides native Go communication with Ceph Tentacle MON/MGR
// and explicitly targeted OSD/MDS daemons over authenticated msgr2.1: raw
// commands, wire maps and subscriptions, and bounded object requests.
// Callers own command construction, result interpretation and management policy.
// No Ceph installation is required on the client host. See README.md for the
// current verification status.
//
// Dial returns a Client that lives until Close. The context that opens an OSD,
// MDS, MDS session or MGR service handle bounds only that setup; the handle
// lives until its own Close, Client.Close or a terminal failure it reports.
// Any other context bounds only the call that receives it, with one exception:
// the context of a Client Watch method (WatchConfig, WatchDigest, WatchLogs,
// WatchServiceMap, WatchOSDMaps, WatchFSMapUser, WatchMDSMaps) also bounds the
// returned MON subscription stream. OSDConnection.WatchObject and NotifyObject
// use their context for registration only; canceling it afterwards changes
// neither the handle nor the remote registration. Closing the stream or the
// OSD connection ends local delivery only and sends no UNWATCH. Only a
// successful OSDWatch.Unwatch confirms that the OSD removed a watch: one that
// returns an OutcomeUnknownError may have removed it, and a watch whose
// connection ends without Unwatch can still expire on the OSD after its
// timeout. A closed stream keeps an earlier terminal cause, such as an
// overflow or a source failure, instead of its closed error.
//
// A daemon command or an OSD request that fails after its transmission started
// returns an OutcomeUnknownError: the daemon may have executed it, and the
// client never sends it again on its own. CephFS MDS requests separate three
// cases. MDSSession.Submit returns once the request is queued, and the context
// of MDSRequestCall.Wait or WaitSafe bounds only that wait: it returns the bare
// context error while the call stays pending and can be waited on again. On a
// resumable MDS connection, Messenger resume retransmits unacknowledged frames
// of the same session with their original sequence and transaction ID; that is
// delivery of the same request, not a new one. Sending a request again
// (MDSSession.ResubmitForwarded after a forward) is always an explicit caller
// action. Only loss of the pending call, when the session ends before its
// reply, resolves it with an OutcomeUnknownError. Methods with other outcome
// rules, such as MDSSession.SendCaps and mgrservice.Open, document them.
//
// This package is the one home of the public vocabulary: Key,
// ConnectionMode, Command, Result, CommandError, OutcomeUnknownError,
// ErrClosed, ErrLimitExceeded and the other exported errors. Other packages
// of this module, including the client core in internal/client, never
// redeclare, alias or forward these names. Where a name denotes an internal
// value (ErrClosed is the session package's closed error, ErrLimitExceeded
// the wire limit error), internal code returns that value, and this package
// passes the sentinels only it defines, such as ErrManagerChanged, to the
// core. errors.Is and errors.As therefore match a public name whichever
// package produced the error.
package cephmsgr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// ErrClosed reports that Client.Close, or Close of the OSD or MDS connection
// in use, ended the operation. A command or request whose transmission had
// already started reports it as the Cause of an OutcomeUnknownError instead.
var ErrClosed = session.ErrClosed
var ErrManagerChanged = errors.New("ceph: active manager changed")

// ErrMalformedMessage identifies invalid Messenger framing or message encoding.
// A complete malformed payload may also wrap io.ErrUnexpectedEOF from decoding;
// check this marker before treating that cause as a transient connection loss.
// Started commands still have an OutcomeUnknownError and are never replayed.
var ErrMalformedMessage = msgr.ErrFrame

// ErrLimitExceeded identifies a command or MON control message rejected by its
// size preflight, or wire data rejected by a frame, byte-length,
// collection-count or authentication
// transcript bound. Some bounds are fixed rather than
// configurable through MaxFrameSize. Check ErrMalformedMessage independently:
// a valid frame can exceed a local limit, while an invalid encoded length or
// count can identify both errors. Started commands still have an
// OutcomeUnknownError and are never replayed. Watch buffer overflow, waiting
// for a MaxInFlight slot and invalid option values have separate errors.
var ErrLimitExceeded = wire.ErrLimit

// ErrKeepaliveTimeout means an established connection received no complete
// Messenger frame within KeepaliveTimeout. Started commands remain uncertain.
var ErrKeepaliveTimeout = session.ErrKeepaliveTimeout

// OutcomeUnknownError reports that a command or request was being written to
// the daemon, or had been written, when its call failed. The daemon may have
// received and executed it, may still execute it, or may never see it; the
// client cannot tell which. Cause holds the local failure, for example
// context.Canceled or context.DeadlineExceeded from the call's context,
// ErrClosed, ErrKeepaliveTimeout, ErrManagerChanged, a connection error, or an
// ErrMalformedMessage reply that arrived but could not be decoded. errors.Is
// sees through it to that cause, so check for it with errors.As first:
//
//	var unknown *cephmsgr.OutcomeUnknownError
//	if errors.As(err, &unknown) {
//		// The mutation may have been applied. Do not resend it blindly.
//	}
//
// A local timeout or cancellation after transmission ends only the local
// wait; it neither cancels nor rolls back remote execution, so it is no
// evidence that a mutation failed and no justification for sending it again.
// The client never re-executes such a command or request, including after MON
// or MGR failover, ticket renewal or reconnection. Before acting again, read
// the resulting cluster state independently, or rely on an operation whose
// repetition is harmless by its own definition. Failures that occur before
// transmission starts return their cause without this wrapper.
//
// Transmission starts when the session's writer takes the command, before
// its first byte leaves, so a failure such as setting the write deadline is
// already uncertain; this errs toward uncertainty, never toward a false "not
// sent". A call issued after the session recorded the loss of its connection,
// or admitted but not yet taken by the writer, gets the session's cause
// without this wrapper.
type OutcomeUnknownError = session.OutcomeUnknownError

// AuthenticationError is an explicit server rejection of authentication or
// renewal. It preserves the method and server result code for errors.As.
// It may also be the cause of an OutcomeUnknownError for a started command.
type AuthenticationError = cephx.AuthenticationError

// Key is an opaque CephX credential. Formatting redacts its key material.
type Key struct{ value cephx.Key }

// ParseKey decodes one base64 CephX secret, the value after "key =" in a
// keyring, and accepts only AES and Tentacle aes256k keys. The caller selects
// the identity and loads any keyring or configuration text.
func ParseKey(base64Key string) (Key, error) {
	k, err := cephx.ParseKey(base64Key)
	return Key{value: k}, err
}
func (k Key) String() string   { return k.value.String() }
func (k Key) GoString() string { return k.String() }

// ConnectionMode selects the authenticated Messenger transport for every MON,
// MGR, OSD and MDS connection, including renewal, recovery and named MON tell sessions.
type ConnectionMode uint8

const (
	// SecureMode encrypts and authenticates frames with AES-GCM. It is the default.
	SecureMode ConnectionMode = iota
	// CRCMode uses unencrypted frames protected by CRC32C after CephX
	// authentication and transcript verification. CRC32C detects corruption;
	// it does not provide cryptographic integrity for subsequent traffic.
	CRCMode
)

func (mode ConnectionMode) sessionMode() session.ConnectionMode {
	return connect.SessionMode(uint8(mode))
}

type Options struct {
	// Monitors are host:port endpoints, optionally prefixed with v2: and
	// suffixed with /nonce. IPv6 addresses must be bracketed; %zone is unsupported.
	Monitors []string
	// Identity is the CephX client entity name, client.<id>. Every MON, MGR,
	// OSD and MDS session of the client authenticates as this identity.
	Identity string
	// Key is the Identity's secret from ParseKey.
	Key Key
	// ConnectionMode defaults to SecureMode. Only this mode is offered to
	// every peer; an unsupported or different selection fails without fallback.
	ConnectionMode ConnectionMode
	// EnableOSD requests and renews OSD service tickets in addition to MON/MGR
	// credentials. OpenOSD requires this explicit opt-in. It does not subscribe
	// to OSDMap or enable placement, routing or automatic object retries.
	EnableOSD bool
	// EnableOSDCachePools negotiates OSD_CACHEPOOL on MON and OSD sessions.
	// It requires EnableOSD and permits the bounded IgnoreCache request flag
	// and the copy source cache flags (OSDCopyFromInput SourceIgnoreOverlay,
	// SourceIgnoreCache); it adds no cache-tier discovery, routing, promotion
	// or replay policy.
	EnableOSDCachePools bool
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
	// one address nonce (State.AddressNonce), so an MDS eviction blocklist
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
	// tag): it reads the directory's charmap (MDSInodeStat
	// DecodeOptionalMetadata), refuses a name that is not valid in its
	// encoding, applies its normalization and, when it is case-insensitive,
	// case folding, sends the result as the path component and the original
	// spelling as MDSRequest.AlternateName, and uses the transformed name
	// wherever the name travels again (lookups, MDSCapReconnect paths). Native
	// clients list the alternate name of a case-insensitive directory's entry
	// as its name. The library validates, normalizes and folds nothing; a
	// directory's charmap is inherited by a new subdirectory. A new MDS
	// incarnation keeps the declaration from its session map: reconnect sends
	// no feature bits.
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
	// this client. Defaults to 16; valid values are 1 through 1024. Close an
	// OSDConnection to release its slot. It is independent of MaxInFlight.
	MaxOSDConnections int
	// MaxBufferedOSDMapBytes bounds each OSD connection's unread map queue.
	// Defaults to MaxFrameSize; valid values are 1 KiB through 1 GiB. The
	// queue also permits at most 64 batches. Overflow fails that OSD session
	// instead of dropping incremental maps needed by the caller's map layer.
	MaxBufferedOSDMapBytes uint32
	// Hostname is sent unchanged in every MON subscription and effective-config
	// request for this client's lifetime. Empty is the default. The client does
	// not look up, normalize or shorten an operating-system hostname.
	Hostname string
	// ExpectedFSID pins the cluster UUID. When empty, the first authenticated
	// MonMap establishes the FSID used to validate all later maps.
	ExpectedFSID string
	// ConnectTimeout bounds each endpoint's setup, additional bootstrap
	// retries after transient connection errors, and retired MON draining.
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
	// DialContext defaults to net.Dialer.DialContext. Custom implementations
	// must honor context cancellation; useful for proxies and in-process tests.
	// For hostname monitor seeds, RemoteAddr must identify the resolved Ceph
	// peer as a *net.TCPAddr or provide a numeric IP:port through String().
	DialContext func(context.Context, string, string) (net.Conn, error)
}

// Command is one raw Ceph command. The caller owns its construction and the
// interpretation of the result. Each channel (MonCommand, MgrCommand, MonTell,
// MgrTell, MonTellTo, MgrTellTo, OSDConnection.Command and PGCommand,
// MDSConnection.Command) stands alone: one that works proves nothing about
// another. A command is an unknown outcome exactly when its transmission had
// started; an unavailable or wrong target found before that returns its
// cause, and a daemon's refusal is a completed reply carrying the signed code
// in a CommandError, never retried. No channel has a typed administrative
// API, wildcard target expansion, local admin socket or HTTP module endpoint.
type Command struct {
	// JSON is one Ceph command object with a non-empty string prefix.
	JSON  json.RawMessage
	Input []byte
}

// Result is a received command reply: the binary-capable output, the status
// string and the original server code, which is not translated to a host
// errno. A Result returned with an OutcomeUnknownError is not a decoded reply;
// at most it retains the raw output of a reply that could not be decoded.
type Result struct {
	Data    []byte
	Message string
	Code    int32
}

// CommandError is returned with a Result whose server code is negative. The
// daemon replied, so the outcome is known: the command reported failure.
type CommandError struct {
	Code    int32
	Message string
}

func (e *CommandError) Error() string {
	return fmt.Sprintf("ceph: command code %d: %s", e.Code, e.Message)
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
// OutcomeUnknownError and the command is never sent again. A negative server
// code returns *CommandError with the preserved Result. The wire message is
// MMonCommand (type 50), answered by type 51.
func (c *Client) MonCommand(ctx context.Context, command Command) (Result, error) {
	return c.command(ctx, command, monitorCommand, "")
}

// MgrCommand sends a raw MGR module command to the active MGR, waiting under
// ctx for an available MGR in the MgrMap and opening its session on demand.
// Uncertainty, replay and server-code handling follow MonCommand; an active
// MGR change after transmission starts reports ErrManagerChanged as the Cause
// of an OutcomeUnknownError. The wire message is MMgrCommand (type 0x709),
// answered by type 0x70a.
func (c *Client) MgrCommand(ctx context.Context, command Command) (Result, error) {
	return c.command(ctx, command, managerCommand, "")
}

// MonTell sends a daemon-local command to the currently admitted MON. Its
// target can change after recovery or ticket renewal. It does not select a
// monitor by name, send to a quorum, or replay an uncertain command.
// The server requires MON read, write and execute capabilities for tell.
// The wire message is MCommand (type 97), answered by type 98.
func (c *Client) MonTell(ctx context.Context, command Command) (Result, error) {
	return c.command(ctx, command, monitorTell, "")
}

// MgrTell sends a daemon-local command to the current active MGR. These commands
// use the daemon's admin command schema, distinct from MGR module commands, and
// require the server's allow-all MGR capability. Context cancellation ends the
// local wait; an uncertain command is never replayed after recovery. The wire
// message is MCommand (type 97), answered by type 98.
func (c *Client) MgrTell(ctx context.Context, command Command) (Result, error) {
	return c.command(ctx, command, managerTell, "")
}

func (c *Client) command(ctx context.Context, command Command, operation commandOperation, managerName string) (Result, error) {
	mgr := operation == managerCommand || operation == managerTell
	tell := operation == monitorTell || operation == managerTell
	var result Result
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if c.core.Ctx.Err() != nil {
		return result, ErrClosed
	}
	if uint64(len(command.JSON))+uint64(len(command.Input))+256 > uint64(c.options.MaxFrameSize) {
		return result, fmt.Errorf("ceph: command exceeds frame limit: %w", ErrLimitExceeded)
	}
	select {
	case c.core.Calls <- struct{}{}:
		defer func() { <-c.core.Calls }()
	case <-ctx.Done():
		return result, ctx.Err()
	case <-c.core.Ctx.Done():
		return result, ErrClosed
	}
	// A ready slot can race cancellation or Close. Check both lifetimes
	// again before validating JSON or copying caller-owned bulk input.
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if c.core.Ctx.Err() != nil {
		return result, ErrClosed
	}
	var object struct {
		Prefix string `json:"prefix"`
	}
	if err := json.Unmarshal(command.JSON, &object); err != nil || strings.TrimSpace(object.Prefix) == "" {
		return result, errors.New("ceph: command JSON requires a string prefix")
	}
	jsonCommand := string(command.JSON)
	input := append([]byte(nil), command.Input...)
	var s *session.Session
	var err error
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
		request = msgr.TellCommand(fsid, []string{jsonCommand}, input)
	} else {
		request = msgr.CommandMessage(mgr, fsid, []string{jsonCommand}, input)
	}
	var reply message.Message
	var binding *client.ManagerBinding
	if managerName != "" {
		binding, err = c.namedManagerBinding(ctx, managerName)
		if err != nil {
			return result, err
		}
	}
	for {
		if mgr {
			s, err = c.core.ManagerFor(ctx, binding)
		} else {
			s, err = c.core.Monitor(ctx)
		}
		if err != nil {
			return result, err
		}
		reply, err = s.Call(ctx, request)
		var unknown *OutcomeUnknownError
		if binding == nil && errors.Is(err, session.ErrRetired) && !errors.As(err, &unknown) {
			// Retirement rejected this call before admission. Resolve the
			// new session; never resend a call whose transmission started.
			continue
		}
		break
	}
	if err != nil {
		if binding != nil && errors.Is(err, ErrManagerChanged) {
			var unknown *OutcomeUnknownError
			if errors.As(err, &unknown) {
				return result, &OutcomeUnknownError{Cause: errors.Join(unknown.Cause, ErrManagerTargetChanged)}
			}
			return result, errors.Join(err, ErrManagerTargetChanged)
		}
		return result, err
	}
	code, message, err := msgr.CommandReply(reply, c.options.MaxFrameSize)
	if err != nil {
		// A received but undecodable reply does not establish whether the
		// command succeeded. Keep raw output and retire the invalid session.
		result.Data = append([]byte(nil), reply.Data...)
		cause := fmt.Errorf("%w: invalid command reply: %w", msgr.ErrFrame, err)
		s.Fail(cause)
		return result, &OutcomeUnknownError{Cause: cause}
	}
	result = Result{Data: append([]byte(nil), reply.Data...), Message: message, Code: code}
	if code < 0 {
		return result, &CommandError{Code: code, Message: message}
	}
	return result, nil
}
