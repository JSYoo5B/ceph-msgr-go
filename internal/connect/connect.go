// Package connect holds the helpers that the client side (control.Client and
// the client core in internal/client) and the daemon roles share to reach and
// authenticate a Ceph peer: monitor seed and dial address forms, the CephX
// credential snapshots taken before a handshake, the connection-mode mapping,
// and the MonMap/MgrMap message header check.
package connect

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// SeedAddress parses a monitor seed, host:port optionally prefixed with v2:
// and suffixed with /nonce, into its dial string and the msgr2 address that
// SERVER_IDENT must match. A hostname seed leaves the address endpoint unset.
func SeedAddress(seed string) (string, ceph.Address, error) {
	var a ceph.Address
	a.Type = ceph.AddressMsgr2
	if strings.HasPrefix(seed, "v1:") {
		return "", a, errors.New("ceph: msgr1 monitor address unsupported")
	}
	seed = strings.TrimPrefix(seed, "v2:")
	if i := strings.LastIndex(seed, "/"); i >= 0 {
		n, err := strconv.ParseUint(seed[i+1:], 10, 32)
		if err != nil {
			return "", a, errors.New("ceph: invalid address nonce")
		}
		a.Nonce = uint32(n)
		seed = seed[:i]
	}
	host, port, err := net.SplitHostPort(seed)
	if err != nil || host == "" {
		return "", a, fmt.Errorf("ceph: monitor must be host:port: %q", seed)
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 {
		return "", a, errors.New("ceph: invalid monitor port")
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		if ip.Zone() != "" {
			return "", a, errors.New("ceph: IPv6 monitor seed zones are unsupported")
		}
		a.Endpoint = netip.AddrPortFrom(ip, uint16(n))
	}
	return seed, a, nil
}

// DialAddress returns the dial string of a learned wire address, keeping an
// IPv6 scope ID as the zone.
func DialAddress(a ceph.Address) string {
	ip := a.Endpoint.Addr()
	if a.ScopeID != 0 && ip.Is6() {
		ip = ip.WithZone(strconv.FormatUint(uint64(a.ScopeID), 10))
	}
	return netip.AddrPortFrom(ip, a.Endpoint.Port()).String()
}

// CopyAuth returns a copy of auth whose ticket map can be changed without
// affecting the published snapshot.
func CopyAuth(auth *cephx.Client) *cephx.Client {
	copyAuth := *auth
	copyAuth.Tickets = make(map[uint32]cephx.Ticket, len(auth.Tickets))
	for id, t := range auth.Tickets {
		copyAuth.Tickets[id] = t
	}
	return &copyAuth
}

// InvalidateAuthTickets returns a copy of auth whose tickets are all due for
// renewal.
func InvalidateAuthTickets(auth *cephx.Client) *cephx.Client {
	invalidated := CopyAuth(auth)
	for id, ticket := range invalidated.Tickets {
		// Tentacle keeps AUTH rotating keys during a service-key wipe. Retain
		// the old proof and session key for secure global-ID reclamation.
		ticket.Expires, ticket.RenewAfter = time.Time{}, time.Time{}
		invalidated.Tickets[id] = ticket
	}
	return invalidated
}

// ValidateMapMessageHeader checks the message header version of MMonMap and
// MMgrMap.
func ValidateMapMessageHeader(m message.Message) error {
	// MMonMap and MMgrMap support message header version 1. Their nested map
	// envelopes have independent versions; a newer compatible header is valid.
	if (m.Type == ceph.MonMapMessage || m.Type == ceph.MgrMapMessage) && m.CompatVersion > 1 {
		return fmt.Errorf("%w: map message compatibility version %d: %w", message.ErrFrame, m.CompatVersion, wire.ErrVersion)
	}
	return nil
}

// MonTarget is one MON dial candidate: the dial string and the full address
// SERVER_IDENT must match.
type MonTarget struct {
	Endpoint string
	Address  ceph.Address
}

// MonPreference puts the healthy admitted target first or a failed endpoint last.
type MonPreference struct {
	Admitted *MonTarget
	Failed   MonTarget // Original dial string and peer address returned by DialPeer.
}

// MonTargets returns the seeds, then the learned MonMap addresses. When the
// current MON session is admitted and healthy and its exact target is still
// listed, that target moves to the front: routine renewal re-authenticates to
// the MON that already admitted this GlobalID, instead of first spending the
// setup timeout on an unreachable earlier seed while the rotating keys behind
// the reclaim proof age (native Tentacle refuses a reclaim whose rotating AUTH
// secret expired with -13). The other targets keep their order as fallbacks.
// After daemon session loss, defer the dial string and every target at the
// resolved socket endpoint. A learned address can have a different nonce
// or spelling. Keep each candidate's full identity for the next handshake.
// Every attempt presents the same GlobalID and current AUTH ticket.
func MonTargets(seeds []string, learned []ceph.Address, preference MonPreference) ([]MonTarget, []error) {
	var failures []error
	targets := make([]MonTarget, 0, len(seeds)+len(learned))
	for _, seed := range seeds {
		endpoint, address, err := SeedAddress(seed)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		targets = append(targets, MonTarget{Endpoint: endpoint, Address: address})
	}
	for _, address := range learned {
		// A dial string cannot retain all authenticated address fields.
		// SERVER_IDENT compares the full target, including IPv6 scope/flow.
		targets = append(targets, MonTarget{Endpoint: DialAddress(address), Address: address})
	}
	seen := make(map[MonTarget]bool, len(targets))
	targets = slices.DeleteFunc(targets, func(t MonTarget) bool {
		if seen[t] {
			return true
		}
		seen[t] = true
		return false
	})
	priority := func(t MonTarget) int {
		switch {
		case preference.Admitted != nil && t == *preference.Admitted:
			return -1
		case t.Endpoint == preference.Failed.Endpoint:
			return 1
		case t.Address.Endpoint.IsValid() && t.Address.Endpoint == preference.Failed.Address.Endpoint &&
			t.Address.ScopeID == preference.Failed.Address.ScopeID:
			return 1
		}
		return 0
	}
	slices.SortStableFunc(targets, func(a, b MonTarget) int { return priority(a) - priority(b) })
	return targets, failures
}

// AllMonitorsRefused reports whether every cause in a failed MON hunt is an
// explicit authentication refusal. A timeout, even joined with a refusal,
// leaves the result inconclusive. Keep the original error for callers.
func AllMonitorsRefused(err error) bool {
	switch e := err.(type) {
	case *ceph.AuthenticationError:
		return true
	case interface{ Unwrap() []error }:
		causes := e.Unwrap()
		for _, cause := range causes {
			if !AllMonitorsRefused(cause) {
				return false
			}
		}
		return len(causes) > 0
	case interface{ Unwrap() error }:
		return AllMonitorsRefused(e.Unwrap())
	}
	return false
}

// Mode is the transport mode an options ConnectionMode selects: zero is
// messenger.SecureMode, and an unknown value returns zero, which the options
// checks refuse.
func Mode(mode messenger.ConnectionMode) messenger.ConnectionMode {
	switch mode {
	case 0:
		return messenger.SecureMode
	case messenger.SecureMode, messenger.CRCMode:
		return mode
	}
	return 0
}

// CompressionName renders a negotiated onwire compression method as the
// public state reports it: "" (none), "snappy", "zstd" or "zlib".
func CompressionName(method messenger.Compression) string {
	switch method {
	case messenger.CompressionSnappy:
		return "snappy"
	case messenger.CompressionZstd:
		return "zstd"
	case messenger.CompressionZlib:
		return "zlib"
	default:
		return ""
	}
}

// Endpoint infers a socket endpoint. TCPAddr treats mapped IPv4 as IPv4.
// Custom transports may instead return a numeric IP:port string.
func Endpoint(addr net.Addr) netip.AddrPort {
	if tcp, ok := addr.(*net.TCPAddr); ok && tcp != nil {
		ep := tcp.AddrPort()
		return netip.AddrPortFrom(ep.Addr().Unmap(), ep.Port())
	}
	if addr != nil {
		ep, _ := netip.ParseAddrPort(addr.String())
		return ep
	}
	return netip.AddrPort{}
}

// DialPeer resolves only hostname seeds from the connected socket. Numeric
// seeds and learned addresses retain their wire family, nonce and scope.
func DialPeer(ctx context.Context, dial func(context.Context, string, string) (net.Conn, error), endpoint string, address ceph.Address) (net.Conn, ceph.Address, error) {
	conn, err := dial(ctx, "tcp", endpoint)
	if err != nil {
		return nil, address, err
	}
	if !address.Endpoint.IsValid() {
		address.Endpoint = Endpoint(conn.RemoteAddr())
		if !address.Endpoint.IsValid() {
			_ = conn.Close()
			return nil, address, errors.New("ceph: dialer returned no peer IP address")
		}
	}
	return conn, address, nil
}
