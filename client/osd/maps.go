package osd

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ErrMapOverflow fails an OSD session whose unread map queue exceeded its
// byte or batch limit. Accepted batches remain readable; none are coalesced.
var ErrMapOverflow = errors.New("ceph: OSD map queue exceeded")

// MapBatch preserves a MOSDMap publication from an authenticated MON or OSD.
// OldestMap and NewestMap are the server's advertised trim/latest epochs,
// which can extend beyond the included blobs; both are absent (zero) in v1.
// They do not describe a map applied by this library. Each slice belongs to the
// caller. Blob Data slices are views into RawFront. Retaining even a small
// blob keeps the complete envelope alive. Clone a blob before keeping it
// independently if the rest of the batch can be dropped.
//
// In MOSDMap 4/3 the default full and incremental pool records are
// pg_pool_t 14/5. They preserve HASHPSPOOL but omit target and pending PG
// counts, resend epochs, application metadata, pool options, stretch peering
// and optimized EC shard data. OSDs send classic v6 without upmap overrides.
// MON maps include upmap and, from Reef, primary overrides.
//
// With control.Options.EnableFullOSDMapEncoding, MONs can deliver stored
// records through version 30 on Quincy to Squid, 32 on Tentacle and 33 on
// Umbrella. Older epochs and release floors can still select earlier forms.
// Validate each record before using it for placement or resend decisions.
type MapBatch struct {
	FSID                      ceph.FSID
	Version, CompatVersion    uint16
	OldestMap, NewestMap      uint32
	FullMaps, IncrementalMaps []cephmaps.OSDBlob
	RawFront                  []byte
}

// NextMap receives the next queued map publication on this OSD connection.
// It does not subscribe on MON, request a map, calculate placement, change
// request epochs, or retry requests. OSDs may send maps when a request uses
// an older epoch. A caller needing a complete map chain must acquire and
// apply it in its own map layer; delivery is not a lossless subscription.
//
// Drain maps even if you discard them. An empty queue accepts one batch.
// A further batch that would exceed 64 batches or MaxBufferedOSDMapBytes
// fails the connection with ErrMapOverflow.
//
// Concurrent calls each receive a batch at most once. ctx cancels only this
// wait, and an already canceled context consumes nothing. Accepted batches
// drain before the stable terminal cause of a failed or closed connection.
func (o *Connection) NextMap(ctx context.Context) (MapBatch, error) {
	return client.NextStreamItem(ctx, o.client.core, o.ctx, func() (MapBatch, bool, <-chan struct{}, error) {
		return o.mapQueue.Poll(o.mapTerminal)
	}, o.stopMaps, o.session)
}

func (o *Connection) stopMapsLocked(err error) {
	if o.mapTerminal == nil {
		o.mapTerminal = err
		o.mapQueue.Wake()
	}
}

func (o *Connection) stopMaps(err error) {
	o.client.core.Mu.Lock()
	o.stopMapsLocked(err)
	o.client.core.Mu.Unlock()
}

func (o *Connection) acceptsMapLocked(source *messenger.Session) bool {
	c := o.client
	return !c.core.Closed && !o.closed && c.osdConns().conns.Get(o.target.ID) == o && o.session == source && o.mapTerminal == nil && c.core.Auth.GlobalID == o.globalID
}

func (o *Connection) handleMap(source *messenger.Session, m message.Message) error {
	c := o.client
	c.core.Mu.Lock()
	accept, fsid := o.acceptsMapLocked(source), c.core.FSID
	c.core.Mu.Unlock()
	if !accept {
		return nil
	}
	decoded, err := maps.DecodeOSDMessage(m, c.options.MaxFrameSize)
	if err == nil && decoded.FSID != fsid {
		err = errors.New("OSD map belongs to a different cluster")
	}
	if err != nil {
		err = fmt.Errorf("%w: invalid OSD map: %w", message.ErrFrame, err)
	}
	batch := publicOSDMapBatch(m, decoded)
	// RawFront owns all blob bytes; per-blob slices are views into that buffer.
	// Count envelope and slice metadata conservatively without double counting.
	size := osdMapBatchBytes(batch)
	c.core.Mu.Lock()
	defer c.core.Mu.Unlock()
	if !o.acceptsMapLocked(source) {
		return nil
	}
	if err != nil {
		// The session owns first-cause arbitration. A writer may already
		// have failed while this callback decoded outside the client lock.
		// NextMap and onClose observe the winning Session.Err after Fail.
		return err
	}
	if !o.mapQueue.Offer(batch, size, uint64(c.options.MaxBufferedOSDMapBytes)) {
		return ErrMapOverflow
	}
	return nil
}

// publicOSDMapBatch adds the MOSDMap header versions, which OSDMessage does
// not carry, to the decoded envelope.
func publicOSDMapBatch(m message.Message, decoded cephmaps.OSDMessage) MapBatch {
	return MapBatch{
		FSID:            decoded.FSID,
		Version:         m.Version,
		CompatVersion:   m.CompatVersion,
		OldestMap:       decoded.OldestMap,
		NewestMap:       decoded.NewestMap,
		RawFront:        decoded.RawFront,
		FullMaps:        decoded.FullMaps,
		IncrementalMaps: decoded.IncrementalMaps,
	}
}

func osdMapBatchBytes(batch MapBatch) uint64 {
	return 512 + uint64(len(batch.RawFront)) + 64*uint64(len(batch.FullMaps)+len(batch.IncrementalMaps))
}
