package messenger

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// LosslessPolicy selects restart and connection ownership rules.
type LosslessPolicy uint8

const (
	// PeerReuse resets retained messages when a peer restarts.
	PeerReuse LosslessPolicy = iota
	// PeerNoReset retains messages and answers changed cookies with a partial reset.
	PeerNoReset
	// StatefulServer only accepts connections and requires a nil Dial.
	StatefulServer
	// BoundServer also requires the same authenticated entity and global ID on resume.
	BoundServer
)

func (p LosslessPolicy) server() bool { return p == StatefulServer || p == BoundServer }

// LosslessConfig configures the lossless sessions of one endpoint.
type LosslessConfig struct {
	// Self is this endpoint's entity type and PeerType its peers'.
	Self, PeerType uint8
	// Name is the default CLIENT_IDENT gid. AcceptPolicy.ServerID supplies
	// the SERVER_IDENT gid.
	Name uint64
	// NameOf, when set, supplies the gid for each CLIENT_IDENT in place
	// of Name and an epoch recorded as LinkIdentity.NameEpoch. Change
	// the epoch whenever the name changes, even back to an earlier name.
	// The link lock is held during the call. Return promptly and avoid
	// calling back into the link.
	NameOf func() (name, epoch uint64)
	// Addresses is this endpoint's address vector, sent in CLIENT_IDENT and
	// SESSION_RECONNECT; its msgr2 entry decides connection races.
	Addresses []ceph.Address
	// Supported and Required are the feature masks sent to a peer; Required
	// includes MSG_ADDR2 and lies within Supported.
	Supported, Required uint64
	Mode                ConnectionMode
	// Compression lists the onwire methods this endpoint offers a peer it
	// dials, as DialConfig.Compression. What it accepts from a peer that
	// dials is AcceptPolicy.Compression. NewLossless copies this list
	// and rejects methods without a codec.
	Compression []Compression
	// HandshakeLimit bounds logical segment bytes per frame during setup.
	// MessageLimit applies to established sessions. NewLossless rejects
	// zero for either field. Match MessageLimit to the effective limit of
	// the AcceptPolicy using this registry.
	HandshakeLimit, MessageLimit uint32
	// Authenticator returns the authenticator of one outgoing connection.
	Authenticator func() (Authenticator, error)
	// Dial opens a connection to a peer's msgr2 address.
	Dial func(ctx context.Context, address ceph.Address) (net.Conn, error)
	// HandshakeTimeout bounds one outgoing connection attempt; WriteTimeout
	// one frame write. Both default to ten seconds.
	HandshakeTimeout, WriteTimeout time.Duration
	// KeepaliveInterval and KeepaliveTimeout: KEEPALIVE2 is sent every
	// interval, and a transport that received nothing for the timeout
	// faults. Defaults are 15 and 45 seconds respectively.
	KeepaliveInterval, KeepaliveTimeout time.Duration
	// InitialBackoff and MaxBackoff pace reconnection (defaults 0.2 s and
	// 15 s, native ms_initial_backoff and ms_max_backoff).
	InitialBackoff, MaxBackoff time.Duration
	// MaxQueued defaults to 1024 and bounds a link's queued and unacknowledged messages;
	// MaxInboundMessages and MaxInboundBytes its undelivered inbound ones
	// (defaults 64 and MessageLimit). Each inbound message counts its
	// segments plus 64 bytes. The byte bound refuses a message only behind
	// others: one that MessageLimit admitted is always queued when nothing
	// is undelivered.
	MaxQueued, MaxInboundMessages, MaxInboundBytes int
	// MaxQueuedBytes optionally bounds the sum of outbound frame sizes per
	// link, including copies in progress and writes awaiting ACK. Replay
	// keeps the original charge. Zero leaves only MaxQueued and MessageLimit.
	// Transport buffers and caller-owned storage are outside this budget.
	MaxQueuedBytes uint64
	// Policy defaults to PeerReuse.
	Policy LosslessPolicy
	// DecodeSession runs before acknowledgement under the link lock. It
	// receives the link for identification only and must not call its
	// methods, modify the identity or block on work needing the link.
	// It may share message segments with its result. An error ends the
	// link with ErrLinkMessageRefused without delivering the message.
	DecodeSession func(*Link, LinkIdentity, message.Message) (any, error)
}

var (
	// ErrLinkOverflow ends a link whose undelivered inbound messages
	// exceeded their bounds or whose peer sent a frame larger than
	// MessageLimit.
	ErrLinkOverflow = errors.New("ceph messenger: lossless peer inbound buffer exceeded")
	// ErrStaleGeneration refuses a send for a session generation that is
	// no longer current.
	ErrStaleGeneration = errors.New("ceph messenger: send for a previous session generation")
	// ErrLosslessRace is the cause of an accepted connection that lost a
	// connection race (answered with WAIT) or was stale.
	ErrLosslessRace = errors.New("ceph messenger: connection lost a race to an existing session")
	// ErrPeerReset is the cause of messages discarded by a session reset.
	ErrPeerReset = errors.New("ceph messenger: lossless session reset")
	// ErrLinkMessageRefused ends a link whose peer sent a message that
	// LosslessConfig.DecodeSession refused.
	ErrLinkMessageRefused = errors.New("ceph messenger: lossless peer message refused")

	errSuperseded = errors.New("ceph messenger: connection attempt superseded")
	// ErrLinkWait means the peer asked this dial to yield to a competing connection.
	ErrLinkWait = errors.New("ceph messenger: peer answered WAIT")
)

// Lossless holds the lossless sessions of one endpoint. It is safe for
// concurrent use.
type Lossless struct {
	config   LosslessConfig
	self     ceph.Address
	instance *Instance
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup

	mu     sync.Mutex
	links  map[ceph.Address]*Link
	closed bool
}

// NewLossless validates config and applies its defaults. Policies that dial
// require both Dial and Authenticator.
func NewLossless(config LosslessConfig) (*Lossless, error) {
	if config.Mode != SecureMode && config.Mode != CRCMode {
		return nil, errors.New("ceph messenger: invalid connection mode")
	}
	if len(config.Addresses) == 0 || config.Required&RequiredFeatures != RequiredFeatures || config.Required&^config.Supported != 0 {
		return nil, errors.New("ceph messenger: invalid lossless session policy")
	}
	if err := checkCompression(config.Compression); err != nil {
		return nil, err
	}
	defaults := []struct {
		value *time.Duration
		def   time.Duration
	}{
		{&config.HandshakeTimeout, 10 * time.Second}, {&config.WriteTimeout, 10 * time.Second},
		{&config.KeepaliveInterval, 15 * time.Second}, {&config.KeepaliveTimeout, 45 * time.Second},
		{&config.InitialBackoff, 200 * time.Millisecond}, {&config.MaxBackoff, 15 * time.Second},
	}
	for _, d := range defaults {
		if *d.value == 0 {
			*d.value = d.def
		}
		if *d.value < 0 {
			return nil, errors.New("ceph messenger: negative lossless session duration")
		}
	}
	if config.MaxQueued == 0 {
		config.MaxQueued = 1024
	}
	if config.MaxInboundMessages == 0 {
		config.MaxInboundMessages = 64
	}
	if config.MaxInboundBytes == 0 {
		config.MaxInboundBytes = int(config.MessageLimit)
	}
	if config.HandshakeLimit == 0 || config.MessageLimit == 0 || config.MaxInboundBytes <= 0 || config.KeepaliveTimeout <= config.KeepaliveInterval {
		return nil, errors.New("ceph messenger: invalid lossless session bounds")
	}
	if config.MaxQueued < 0 || config.MaxInboundMessages < 0 {
		return nil, errors.New("ceph messenger: negative lossless queue bound")
	}
	if config.Policy > BoundServer || (config.Policy.server() && config.Dial != nil) {
		return nil, errors.New("ceph messenger: invalid lossless policy or server dialer")
	}
	if !config.Policy.server() && (config.Dial == nil || config.Authenticator == nil) {
		return nil, errors.New("ceph messenger: a lossless session policy that dials needs Dial and Authenticator")
	}
	config.Addresses = slices.Clone(config.Addresses)
	config.Compression = slices.Clone(config.Compression)
	r := &Lossless{config: config, self: msgr2Of(config.Addresses), links: make(map[ceph.Address]*Link)}
	instance, err := NewInstance()
	if err != nil {
		return nil, err
	}
	r.instance = instance
	r.ctx, r.cancel = context.WithCancel(context.Background())
	return r, nil
}

// NextGlobalSeq takes the endpoint's next global sequence, as native
// AsyncMessenger::get_global_seq does for every identification.
// Zero signals exhaustion. Accept refuses it before sending SERVER_IDENT.
func (r *Lossless) NextGlobalSeq() uint64 { seq, _ := r.instance.nextGlobalSeq(0); return seq }

// LinkKey is the key a Lossless registry holds a peer's link under: the
// msgr2 entry of its address vector, else its first entry. Callers that
// account for peers before a link exists use it to recognize one peer.
func LinkKey(addresses []ceph.Address) ceph.Address { return msgr2Of(addresses) }

func msgr2Of(addresses []ceph.Address) ceph.Address {
	for _, a := range addresses {
		if a.Type == ceph.AddressMsgr2 {
			return a
		}
	}
	if len(addresses) == 0 {
		return ceph.Address{}
	}
	return addresses[0]
}

// addrLess is native operator< on entity_addr_t: memcmp of its Linux
// little-endian layout (u32 type, u32 nonce, then sockaddr_in or
// sockaddr_in6 with a host-order family and network-order port).
func addrLess(a, b ceph.Address) bool { return bytes.Compare(addrBytes(a), addrBytes(b)) < 0 }

func addrBytes(a ceph.Address) []byte {
	b := make([]byte, 8, 36)
	binary.LittleEndian.PutUint32(b, a.Type)
	binary.LittleEndian.PutUint32(b[4:], a.Nonce)
	ip := a.Endpoint.Addr()
	switch {
	case !a.Endpoint.IsValid():
		b = append(b, make([]byte, 28)...)
	case ip.Is4():
		b = binary.LittleEndian.AppendUint16(b, 2)
		b = binary.BigEndian.AppendUint16(b, a.Endpoint.Port())
		v4 := ip.As4()
		b = append(b, v4[:]...)
		b = append(b, make([]byte, 20)...)
	default:
		b = binary.LittleEndian.AppendUint16(b, 10)
		b = binary.BigEndian.AppendUint16(b, a.Endpoint.Port())
		b = binary.BigEndian.AppendUint32(b, a.FlowInfo)
		v6 := ip.As16()
		b = append(b, v6[:]...)
		b = binary.LittleEndian.AppendUint32(b, a.ScopeID)
	}
	return b
}

// Close ends every link and dial and returns once their workers have.
func (r *Lossless) Close() {
	r.mu.Lock()
	r.closed = true
	links := make([]*Link, 0, len(r.links))
	for _, l := range r.links {
		links = append(links, l)
	}
	clear(r.links)
	r.mu.Unlock()
	r.cancel()
	for _, l := range links {
		l.mu.Lock()
		l.closeLocked(ErrClosed)
		l.mu.Unlock()
	}
	r.wg.Wait()
}

// Live reports that a link to the peer whose address vector is addresses
// exists and is not closed: a CLIENT_IDENT from it continues that link.
func (r *Lossless) Live(addresses []ceph.Address) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	l := r.links[msgr2Of(addresses)]
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.state != linkClosed
}

// MarkDown closes the link to the peer whose address vector is addresses,
// if one exists, with cause: its queued messages finish as not sent and its
// written ones as uncertain, as native mark_down discards a connection's
// queues. A later connection from or to the peer begins a new link. It
// reports whether an open link was closed. A nil cause means ErrClosed.
func (r *Lossless) MarkDown(addresses []ceph.Address, cause error) bool {
	r.mu.Lock()
	l := r.links[msgr2Of(addresses)]
	r.mu.Unlock()
	if l == nil {
		return false
	}
	l.mu.Lock()
	open := l.state != linkClosed
	l.closeLocked(cause)
	l.mu.Unlock()
	r.remove(l)
	return open
}

func (r *Lossless) remove(l *Link) {
	r.mu.Lock()
	if r.links[l.key] == l {
		delete(r.links, l.key)
	}
	r.mu.Unlock()
}
