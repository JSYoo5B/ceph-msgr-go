package cephmsgr

import (
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

// OSDPlacement is selected by the caller from its applied map.
// PG.Seed is the actual folded PG, distinct from Object.Hash. The connection
// primary must match Primary. A replicated pool's requests use NO_SHARD (-1).
// For an erasure-coded pool set Erasure and Shard to the shard the connection
// target holds in the PG's acting set (its position there), which the OSD
// requires in spg_t; the caller derives it from its own map, as for Primary.
// For an optimized pool whose PG has a pg_temp also set PrimaryFirst.
// A request naming NO_SHARD or another shard on an EC PG is treated as
// misdirected and never answered; after a primary change the new primary
// holds a different shard, so derive both from the new map. Operations travel
// unchanged and the pool decides what it supports (an EC pool refuses OMAP
// writes with -95 EOPNOTSUPP). One shape is refused before submission with
// ErrUnsupportedOSDOperation for an erasure-coded placement: a vector that
// combines an extent read (READ, SPARSE_READ, CHECKSUM, CMPEXT) with an
// operation that returns output (STAT, GETXATTR, GETXATTRS, the OMAP reads,
// CALL), because the pinned EC primary runs such a vector again after the
// read and, depending on the order, returns that output once per run and
// runs a CALL's method each time. An extent read the EC primary cannot
// complete (too few shards answer) fails the vector with -EIO at that read
// when it runs again; a later extent read of the same pass whose read also
// failed reports -EIO as its own result although it did not run again, and
// the client keeps these per-op results as the server sent them. A shard
// that misses the object or fails its read with enough shards left is decoded
// around, invisibly to the client. BalanceReads and LocalizeReads are refused
// the same way: the pinned native client sends such a read to a replica only
// on a replicated pool (osdc/Objecter.cc _calc_target), while the OSD would
// serve it on any shard that is not the primary, a path this client keeps
// away from. The
// object-hash profile sends no shard and the OSD maps the raw hash to the
// primary shard itself; it names no placement, so the client cannot refuse
// either shape there. The request-v9 profile refuses every erasure-coded
// placement with ErrUnsupportedOSDOperation before submission.
type OSDPlacement struct {
	PG      OSDPG
	Primary int32
	Erasure bool
	Shard   uint8
	// PrimaryFirst is set exactly when the pool has allow_ec_optimizations and
	// the caller's map holds a pg_temp for this PG.
	PrimaryFirst *OSDPrimaryFirst
}

// OSDPrimaryFirst carries the two pool facts with which an OSD reinterprets
// the erasure-coded shard sent by this client. OSD sessions here do not
// declare SERVER_TENTACLE, so for an optimized pool (allow_ec_optimizations)
// whose PG has a pg_temp the OSD reads spg_t's shard in the pre-Tentacle
// numbering, in which pg_temp lists the primary-eligible shards first, and
// converts it back with OSDMap::pgtemp_undo_primaryfirst (Ceph 20.2.4
// osd/OSD.cc ms_fast_dispatch and dispatch_session_waiting). With it set the
// client encodes the actual Shard in that numbering
// (OSDMap::pgtemp_primaryfirst), so the OSD resolves the shard the caller
// named. Without it a non-zero shard reaches another shard's PG, which
// answers nothing.
type OSDPrimaryFirst struct {
	// PoolSize is the pool's size (k+m) and NonprimaryShards the number of
	// its nonprimary_shards (k-1 for a plugin without a chunk remapping).
	PoolSize, NonprimaryShards uint8
}

// wireShard is the spg_t shard: NO_SHARD for replicated placement.
func (p *OSDPlacement) wireShard() int8 {
	if p == nil || !p.Erasure {
		return -1
	}
	return int8(primaryFirstShard(p.Shard, p.PrimaryFirst))
}

func primaryFirstShard(shard uint8, f *OSDPrimaryFirst) uint8 {
	if f == nil || shard == 0 {
		return shard
	}
	parity := f.PoolSize - f.NonprimaryShards - 1
	if shard >= f.PoolSize-parity {
		return shard + parity + 1 - f.PoolSize
	}
	return shard + parity
}

func validShardPlacement(erasure bool, shard uint8, f *OSDPrimaryFirst) bool {
	if shard > 127 || !erasure && (shard != 0 || f != nil) {
		return false
	}
	return f == nil || f.PoolSize >= 2 && f.PoolSize <= 128 && f.NonprimaryShards < f.PoolSize && shard < f.PoolSize
}

func cloneOSDPrimaryFirst(f *OSDPrimaryFirst) *OSDPrimaryFirst {
	if f == nil {
		return nil
	}
	copy := *f
	return &copy
}

func cloneOSDPlacement(p *OSDPlacement) *OSDPlacement {
	if p == nil {
		return nil
	}
	copy := *p
	copy.PrimaryFirst = cloneOSDPrimaryFirst(p.PrimaryFirst)
	return &copy
}

func (o *OSDConnection) validatePlacement(request OSDRequest) error {
	if o.client.options.OSDProfile == control.OSDProfileObjectHash {
		if request.Placement != nil {
			return fmt.Errorf("%w: actual PG requires the replicated PG profile", osd.ErrRequest)
		}
		return nil
	}
	p := request.Placement
	if p != nil && !validShardPlacement(p.Erasure, p.Shard, p.PrimaryFirst) {
		return fmt.Errorf("%w: a shard is meaningful only for erasure-coded placement", osd.ErrRequest)
	}
	if p != nil && p.Erasure && requestV9(o.client.options.OSDProfile) {
		return fmt.Errorf("%w: the request-v9 profile has no erasure-coded placement", ErrUnsupportedOSDOperation)
	}
	if p != nil && p.Erasure && (request.BalanceReads || request.LocalizeReads) {
		return fmt.Errorf("%w: BalanceReads and LocalizeReads are refused for an erasure-coded placement", ErrUnsupportedOSDOperation)
	}
	if !replicatedPG(o.client.options.OSDProfile) || p == nil || request.Object.Pool < 0 || p.PG.Pool != uint64(request.Object.Pool) || p.Primary != o.target.ID && !request.BalanceReads && !request.LocalizeReads {
		return fmt.Errorf("%w: replicated request requires its explicit PG and connection primary", osd.ErrRequest)
	}
	return nil
}

// replyV8 and requestV9 select the reply and request encodings of the
// replicated profiles; replicatedPG and validProfile match control's own
// predicates for the profile control.Dial accepted.
func replicatedPG(p control.OSDProfile) bool {
	return p == control.OSDProfileReplicatedPG || p == control.OSDProfileReplicatedPGReplyV8 || p == control.OSDProfileReplicatedPGRequestV9ReplyV8
}
func validProfile(p control.OSDProfile) bool {
	return p == control.OSDProfileObjectHash || replicatedPG(p)
}
func replyV8(p control.OSDProfile) bool {
	return p == control.OSDProfileReplicatedPGReplyV8 || requestV9(p)
}
func requestV9(p control.OSDProfile) bool { return p == control.OSDProfileReplicatedPGRequestV9ReplyV8 }

func (o *OSDConnection) decodeRequestAdmissionTarget(m message.Message) (osd.RequestAdmissionTarget, error) {
	switch o.client.options.OSDProfile {
	case control.OSDProfileReplicatedPGRequestV9ReplyV8:
		return osd.DecodeRequestV9AdmissionTarget(m, o.client.options.MaxFrameSize)
	case control.OSDProfileReplicatedPG, control.OSDProfileReplicatedPGReplyV8:
		return osd.DecodeRequestV8AdmissionTarget(m, o.client.options.MaxFrameSize)
	default:
		return osd.RequestAdmissionTarget{}, osd.ErrFeatures
	}
}

// decodeReply selects only the pre-control.Dial profile's strict envelope. Header
// inspection never changes the selected codec or permits protocol fallback.
func (o *OSDConnection) decodeReply(m message.Message) (osd.Reply, error) {
	profile := o.client.options.OSDProfile
	if !validProfile(profile) {
		return osd.Reply{}, fmt.Errorf("%w: unknown OSD profile", osd.ErrFeatures)
	}
	if replyV8(profile) {
		if o.features&(1<<58) == 0 {
			return osd.Reply{}, fmt.Errorf("%w: v8 replies require negotiated NEW_OSDOPREPLY_ENCODING", osd.ErrFeatures)
		}
		return osd.DecodeReplyV8(m, o.client.options.MaxFrameSize)
	}
	return osd.DecodeReply(m, o.client.options.MaxFrameSize)
}
