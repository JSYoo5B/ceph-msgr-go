package control

import (
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// ErrOSDDisabled means an OSD option or call needs Options.EnableOSD.
var ErrOSDDisabled = errors.New("ceph: OSD communication requires EnableOSD")

func validateOSDProfile(options Options) error {
	if !options.OSDProfile.Valid() {
		return fmt.Errorf("%w: unknown OSD profile", ceph.ErrFeatures)
	}
	if (options.OSDProfile.ReplicatedPG() || options.EnableOSDCachePools || options.EnableOSDDefaultCrush) && !options.EnableOSD {
		return ErrOSDDisabled
	}
	if options.EnableOSDDefaultCrush && !options.OSDProfile.ReplyV8() {
		return fmt.Errorf("%w: EnableOSDDefaultCrush requires an OSD profile with v8 replies", ceph.ErrFeatures)
	}
	return nil
}

// OSDProfile selects one implemented wire contract, never arbitrary features.
// It is chosen before Dial, applies to the client's MON and OSD sessions and
// cannot change on an existing client; an unknown value fails locally, and a
// replicated profile without EnableOSD fails before network activity.
// Dial refuses request v9 with ceph.ErrRelease when the minimum MON release
// is below Squid (19). This check covers only the MONs. Each osd.Open needs
// SERVER_SQUID on its target OSD and returns ceph.ErrFeatures if missing.
// Choose request v8 while any Quincy or Reef OSD can serve a request.
// Both v8 profiles work with Quincy through Umbrella OSDs. A change of
// profile requires a new client. There is no fallback on an existing one.
//
// The replicated profiles add RESEND_ON_SPLIT (the incarnation-2 mask
// 1<<21|1<<57 it shares with RADOS_BACKOFF, OSDMAP_PG_UPMAP,
// CRUSH_CHOOSE_ARGS and SERVER_LUMINOUS), OSDHASHPSPOOL (30) and
// NEW_OSDOP_ENCODING (56) to the OSD sessions' supported and required
// features. The MON-only CRUSH admission
// bits are never copied to OSD sessions. A peer that requires a missing bit
// fails negotiation, without a weaker retry. The ReplyV8 profile also
// requires NEW_OSDOPREPLY_ENCODING (58), which shares its bit with
// CRUSH_TUNABLES5, and the v9 profile also requires the SERVER_SQUID mask
// 1<<49|1<<57 (ceph/ceph/blob/v20.2.4/src/include/ceph_features.h). These
// bits select encodings only: no profile evaluates CRUSH, applies maps,
// follows redirects or handles PG splits. A request older than the PG's
// current primary interval, split or force-resend epoch can be dropped by the
// OSD without a reply (osd/PG.cc), and the client never replays it. Native
// acceptance of object requests covers legacy CRUSH with HASHPSPOOL. Clients
// can reach MON and MGR on default clusters, but optimal CRUSH tunables and
// straw2 buckets require bits that no profile offers, so the OSDs refuse the
// client unless Options.EnableOSDDefaultCrush adds them. MSR, upmap routing
// and general pool topologies are unverified.
//
// Every profile accepts exactly one reply version (v6/compat2, or v8/compat2
// for the ReplyV8 profiles); the received header never selects another
// decoder. The v8 and v9 replies carry no reqid, client incarnation or shard,
// so osd.Reply.Submission keeps those locally and validation checks object,
// pool, actual PG, operation vector and retry attempt.
type OSDProfile uint8

const (
	// OSDProfileObjectHash uses v6 requests with a caller-supplied raw hash.
	OSDProfileObjectHash OSDProfile = iota
	// OSDProfileReplicatedPG uses v8 requests and v6 replies with an explicit
	// actual PG, HASHPSPOOL and bounded backoff. It does not implement CRUSH or routing.
	OSDProfileReplicatedPG
	// OSDProfileReplicatedPGReplyV8 uses the same explicit replicated placement
	// and v8 requests, with strict v8/compat2 replies. It additionally requires
	// NEW_OSDOPREPLY_ENCODING before Dial; it does not select placement, follow
	// redirects, replay requests or establish general CRUSH/EC compatibility.
	OSDProfileReplicatedPGReplyV8
	// OSDProfileReplicatedPGRequestV9ReplyV8 uses untraced v9/compat3 requests
	// and strict v8/compat2 replies with explicit replicated placement. The
	// request carries the canonical empty OTEL envelope (version 1, compat 1,
	// length 1, is_valid false), as a native build without Jaeger sends it;
	// nonempty trace input, CRUSH, erasure coding, automatic routing and
	// uncertain-request replay are not provided. An erasure-coded placement
	// is refused with cephosd.ErrOperation (package ceph/osd)
	// before the request takes the call slot, consults the MON session or is
	// given a transaction ID: the v9 request codec sends only NO_SHARD, so
	// an EC shard has no encoding here.
	OSDProfileReplicatedPGRequestV9ReplyV8
)

// These fixed predicates describe the replicated wire contracts; the OSD
// connections of package client/osd select their encodings by them. Keep
// shared placement, control and request capabilities independent of reply
// selection.

// Valid reports whether p is one of the implemented profiles.
func (p OSDProfile) Valid() bool { return p == OSDProfileObjectHash || p.ReplicatedPG() }

// ReplicatedPG reports whether p sends an explicit actual PG (v8 or v9
// requests).
func (p OSDProfile) ReplicatedPG() bool {
	return p == OSDProfileReplicatedPG || p == OSDProfileReplicatedPGReplyV8 || p == OSDProfileReplicatedPGRequestV9ReplyV8
}

// ReplyV8 reports whether p accepts only v8/compat2 replies.
func (p OSDProfile) ReplyV8() bool {
	return p == OSDProfileReplicatedPGReplyV8 || p.RequestV9()
}

// RequestV9 reports whether p sends v9/compat3 requests.
func (p OSDProfile) RequestV9() bool { return p == OSDProfileReplicatedPGRequestV9ReplyV8 }
