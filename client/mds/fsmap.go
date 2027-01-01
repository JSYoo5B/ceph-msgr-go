package mds

import (
	"context"
	"errors"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
)

// ErrFSMapWatchActive rejects a second simultaneous full FSMap subscription.
var ErrFSMapWatchActive = errors.New("ceph: full FSMap watch already active")

// ErrFSMapStreamClosed marks local closure of a full FSMap stream.
var ErrFSMapStreamClosed = errors.New("ceph: full FSMap stream closed")

// FSMapOptions selects the first eligible epoch and bounds unread maps.
type FSMapOptions struct {
	// StartEpoch is inclusive. Zero requests the latest snapshot.
	StartEpoch uint32
	// Once requests a one-time subscription. Otherwise the stream follows changes.
	Once bool
	// MaxBufferedBytes defaults to MaxFrameSize and accepts 1 KiB through 1 GiB.
	// The queue charges conservative decoded storage and holds at most 64 maps.
	// An empty queue accepts any admitted map. Exceeding the budget behind
	// an unread map ends only this watch with ErrMapWatchOverflow.
	MaxBufferedBytes uint32
}

// FSMapUpdate is one owned full map as visible to the authenticated identity.
// RawMap aliases RawFront after the epoch. Treat all slices as read-only.
// MFSMap carries no cluster UUID. SourceGeneration identifies the local MON
// session and cannot distinguish late frames of a previous subscription.
//
// The map's own creation time (btime) has no field here. It exists only in
// structure version 8, which Squid and later releases write. Reef writes
// version 7 without it. The first byte of RawMap is the structure version,
// so a consumer that parses RawMap can tell an absent btime from a zero one.
type FSMapUpdate struct {
	Epoch            uint32
	Filesystems      []cephmds.FilesystemMap
	Standbys         []cephmds.Daemon
	SourceGeneration uint64
	RawFront, RawMap []byte
}

// FSMapStream accepts strictly increasing snapshots. Recovery asks for the
// last accepted epoch plus one. Intermediate epochs may be absent. Overflow
// ends delivery with ErrMapWatchOverflow. The last representable epoch ends
// delivery with ErrMapEpochExhausted, including on a one-time subscription.
type FSMapStream struct{ watch *monMDSMapWatch }

// WatchFSMap registers the single full fsmap watch on owner independently
// of WatchFSMapUser and WatchMaps. Set EnableMDSMaps before control.Dial
// or the error matches ErrDisabled and ceph.ErrFeatures. The MON requires
// read access to the mds service (for example, mon 'allow r') and filters
// by allowed filesystem names. Registration and SubscribeAck prove neither
// permission nor delivery. ctx owns the lifetime including recovery.
// The consumer chooses targets. Use FSMapUpdate.StandbyCommand for an unranked standby.
func WatchFSMap(ctx context.Context, owner *control.Client, options FSMapOptions) (*FSMapStream, error) {
	s, err := refOf(owner).watchMONMDSMap(ctx, fullMap, 0, options.StartEpoch, options.MaxBufferedBytes, options.Once)
	if err != nil {
		return nil, err
	}
	return &FSMapStream{watch: s}, nil
}

// Next transfers one accepted snapshot before the first terminal error.
// A one-time stream normally ends with io.EOF after its first snapshot.
// ctx bounds only this wait. Cancellation consumes nothing.
func (s *FSMapStream) Next(ctx context.Context) (FSMapUpdate, error) {
	q, err := s.watch.next(ctx)
	if err != nil {
		return FSMapUpdate{}, err
	}
	return *q.full, nil
}

// Close stops local registration and waits for the worker. It preserves
// queued snapshots and any earlier terminal error, otherwise recording
// ErrFSMapStreamClosed. It sends no unsubscribe and returns nil.
func (s *FSMapStream) Close() error { return s.watch.close(ErrFSMapStreamClosed) }
