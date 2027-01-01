package osd

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// Placement is selected by the caller from its applied map.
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
// writes with -95 EOPNOTSUPP, except an optimized pool of Umbrella, which
// stores OMAP). One shape is refused before submission with
// cephosd.ErrOperation for an erasure-coded placement: a vector that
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
// placement with cephosd.ErrOperation before submission.
type Placement struct {
	PG      PG
	Primary int32
	Erasure bool
	Shard   uint8
	// PrimaryFirst is set exactly when the pool has allow_ec_optimizations and
	// the caller's map holds a pg_temp for this PG.
	PrimaryFirst *PrimaryFirst
}

// PrimaryFirst carries the two pool facts with which an OSD reinterprets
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
type PrimaryFirst struct {
	// PoolSize is the pool's size (k+m) and NonprimaryShards the number of
	// its nonprimary_shards (k-1 for a plugin without a chunk remapping).
	PoolSize, NonprimaryShards uint8
}

// wireShard is the spg_t shard: NO_SHARD for replicated placement.
func (p *Placement) wireShard() int8 {
	if p == nil || !p.Erasure {
		return -1
	}
	return int8(primaryFirstShard(p.Shard, p.PrimaryFirst))
}

func primaryFirstShard(shard uint8, f *PrimaryFirst) uint8 {
	if f == nil || shard == 0 {
		return shard
	}
	parity := f.PoolSize - f.NonprimaryShards - 1
	if shard >= f.PoolSize-parity {
		return shard + parity + 1 - f.PoolSize
	}
	return shard + parity
}

func validShardPlacement(erasure bool, shard uint8, f *PrimaryFirst) bool {
	if shard > 127 || !erasure && (shard != 0 || f != nil) {
		return false
	}
	return f == nil || f.PoolSize >= 2 && f.PoolSize <= 128 && f.NonprimaryShards < f.PoolSize && shard < f.PoolSize
}

func cloneOSDPrimaryFirst(f *PrimaryFirst) *PrimaryFirst {
	if f == nil {
		return nil
	}
	cloned := *f
	return &cloned
}

func cloneOSDPlacement(p *Placement) *Placement {
	if p == nil {
		return nil
	}
	cloned := *p
	cloned.PrimaryFirst = cloneOSDPrimaryFirst(p.PrimaryFirst)
	return &cloned
}

func (o *Connection) validatePlacement(request Request) error {
	if o.client.options.OSDProfile == control.OSDProfileObjectHash {
		if request.Placement != nil {
			return fmt.Errorf("%w: actual PG requires the replicated PG profile", osdproto.ErrRequest)
		}
		return nil
	}
	p := request.Placement
	if p != nil && !validShardPlacement(p.Erasure, p.Shard, p.PrimaryFirst) {
		return fmt.Errorf("%w: a shard is meaningful only for erasure-coded placement", osdproto.ErrRequest)
	}
	if p != nil && p.Erasure && o.client.options.OSDProfile.RequestV9() {
		return fmt.Errorf("%w: the request-v9 profile has no erasure-coded placement", cephosd.ErrOperation)
	}
	if p != nil && p.Erasure && (request.BalanceReads || request.LocalizeReads) {
		return fmt.Errorf("%w: BalanceReads and LocalizeReads are refused for an erasure-coded placement", cephosd.ErrOperation)
	}
	if !o.client.options.OSDProfile.ReplicatedPG() || p == nil || request.Object.Pool < 0 || p.PG.Pool != uint64(request.Object.Pool) || p.Primary != o.target.ID && !request.BalanceReads && !request.LocalizeReads {
		return fmt.Errorf("%w: replicated request requires its explicit PG and connection primary", osdproto.ErrRequest)
	}
	return nil
}

func (o *Connection) decodeRequestAdmissionTarget(m message.Message) (osdproto.RequestAdmissionTarget, error) {
	switch o.client.options.OSDProfile {
	case control.OSDProfileReplicatedPGRequestV9ReplyV8:
		return osdproto.DecodeRequestV9AdmissionTarget(m, o.client.options.MaxFrameSize)
	case control.OSDProfileReplicatedPG, control.OSDProfileReplicatedPGReplyV8:
		return osdproto.DecodeRequestV8AdmissionTarget(m, o.client.options.MaxFrameSize)
	default:
		return osdproto.RequestAdmissionTarget{}, osdproto.ErrFeatures
	}
}

// decodeObjectReply enforces the profile selected before control.Dial. Header
// inspection never changes the selected codec or permits protocol fallback.
// The session reader sends a matching reply to exactly one pending call.
// Transfer its segments here, including on validation and redirect errors.
func (o *Connection) decodeObjectReply(m message.Message, owned bool) (osdproto.Reply, error) {
	profile := o.client.options.OSDProfile
	if !profile.Valid() {
		return osdproto.Reply{}, fmt.Errorf("%w: unknown OSD profile", osdproto.ErrFeatures)
	}
	if profile.ReplyV8() {
		if o.features&(1<<ceph.FeatureNewOSDOpReplyEncoding) == 0 {
			return osdproto.Reply{}, fmt.Errorf("%w: v8 replies require negotiated NEW_OSDOPREPLY_ENCODING", osdproto.ErrFeatures)
		}
		if !owned {
			return osdproto.DecodeReplyV8(m, o.client.options.MaxFrameSize)
		}
		return osdproto.TakeReply(m, o.client.options.MaxFrameSize, 8)
	}
	if !owned {
		return osdproto.DecodeReply(m, o.client.options.MaxFrameSize)
	}
	return osdproto.TakeReply(m, o.client.options.MaxFrameSize, 6)
}
