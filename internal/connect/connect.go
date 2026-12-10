// Package connect holds the helpers that the client side (cephmsgr.Client and
// the client core in internal/client) and the daemon roles share to reach and
// authenticate a Ceph peer: monitor seed and dial address forms, the CephX
// credential snapshots taken before a handshake, the connection-mode mapping,
// the FSID form and the MonMap/MgrMap message header check.
package connect

import (
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// SeedAddress parses a monitor seed, host:port optionally prefixed with v2:
// and suffixed with /nonce, into its dial string and the msgr2 address that
// SERVER_IDENT must match. A hostname seed leaves the address endpoint unset.
func SeedAddress(seed string) (string, msgr.Address, error) {
	var a msgr.Address
	a.Type = 2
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
func DialAddress(a msgr.Address) string {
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

// Connection mode values of cephmsgr.ConnectionMode. SessionMode maps them to
// the session transport modes.
const (
	SecureMode uint8 = iota
	CRCMode
)

// SessionMode maps a cephmsgr.ConnectionMode value to its session transport
// mode. An unknown value returns zero.
func SessionMode(mode uint8) session.ConnectionMode {
	switch mode {
	case SecureMode:
		return session.SecureMode
	case CRCMode:
		return session.CRCMode
	default:
		return 0
	}
}

// ParseFSID parses a nonzero cluster UUID in its canonical 36-character form.
func ParseFSID(s string) ([16]byte, error) {
	var id [16]byte
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return id, errors.New("ceph: invalid FSID")
	}
	p, err := hex.DecodeString(strings.ReplaceAll(s, "-", ""))
	if err != nil || len(p) != 16 {
		return id, errors.New("ceph: invalid FSID")
	}
	copy(id[:], p)
	if id == [16]byte{} {
		return id, errors.New("ceph: zero FSID")
	}
	return id, nil
}

// ValidateMapMessageHeader checks the message header version of MMonMap and
// MMgrMap.
func ValidateMapMessageHeader(m message.Message) error {
	// MMonMap and MMgrMap support message header version 1. Their nested map
	// envelopes have independent versions; a newer compatible header is valid.
	if (m.Type == msgr.MonMapMessage || m.Type == msgr.MgrMapMessage) && m.CompatVersion > 1 {
		return fmt.Errorf("%w: map message compatibility version %d: %w", msgr.ErrFrame, m.CompatVersion, wire.ErrVersion)
	}
	return nil
}

// MonTarget is one MON dial candidate: the dial string and the full address
// SERVER_IDENT must match.
type MonTarget struct {
	Endpoint string
	Address  msgr.Address
}

// MonTargets returns the seeds, then the learned MonMap addresses. When the
// current MON session is admitted and healthy and its exact target is still
// listed, that target moves to the front: routine renewal re-authenticates to
// the MON that already admitted this GlobalID, instead of first spending the
// setup timeout on an unreachable earlier seed while the rotating keys behind
// the reclaim proof age (native Tentacle refuses a reclaim whose rotating AUTH
// secret expired with -13). The other targets keep their order as fallbacks.
// Every attempt presents the same GlobalID and current AUTH ticket.
func MonTargets(seeds []string, learned []msgr.Address, admitted MonTarget, healthy bool) ([]MonTarget, []error) {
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
	if healthy {
		if i := slices.Index(targets, admitted); i > 0 {
			targets = slices.Insert(slices.Delete(targets, i, i+1), 0, admitted)
		}
	}
	return targets, failures
}
