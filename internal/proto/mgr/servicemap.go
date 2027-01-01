package mgr

import (
	"bytes"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// ServiceDaemon is one registered daemon of a service.
type ServiceDaemon struct {
	GID                  uint64
	Address              ceph.Address
	StartEpoch           uint32
	StartSec, StartNsec  uint32
	Metadata, TaskStatus map[string]string
}

// Service is one named service: its daemons by name and the MGR's summary.
type Service struct {
	Daemons map[string]ServiceDaemon
	Summary string
}

// ServiceMap is a decoded map plus the raw ServiceMap bytes it came from.
type ServiceMap struct {
	Epoch                   uint32
	ModifiedSec, ModifiedNs uint32
	Services                map[string]Service
	Raw                     []byte
}

func joinChild(d, child *wire.Decoder) {
	if child.Err() != nil {
		d.Fail(child.Err())
	}
}

// DecodeServiceMap decodes one MServiceMap front. Newer struct versions are
// read when their compat version permits; appended fields are skipped.
func DecodeServiceMap(m message.Message, limit uint32) (result ServiceMap, err error) {
	defer func() {
		if err != nil {
			result = ServiceMap{}
			err = fmt.Errorf("%w: invalid service map: %w", message.ErrFrame, err)
		}
	}()
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	d, err := codec.ExactDecoder(m, codec.Header{Type: ceph.ServiceMapMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return ServiceMap{}, err
	}
	return decodeServiceMap(d, m.Front)
}

func decodeServiceMap(d *wire.Decoder, raw []byte) (result ServiceMap, err error) {
	_, body := d.Struct(1)
	result.Epoch = body.U32()
	result.ModifiedSec, result.ModifiedNs = body.U32(), body.U32()
	n := body.Count(4, 1<<16)
	result.Services = make(map[string]Service, n)
	for i := 0; i < n && body.Err() == nil; i++ {
		name := body.String()
		_, svc := body.Struct(1)
		count := svc.Count(4, 1<<16)
		service := Service{Daemons: make(map[string]ServiceDaemon, count)}
		for j := 0; j < count && svc.Err() == nil; j++ {
			daemonName := svc.String()
			version, dm := svc.Struct(2)
			daemon := ServiceDaemon{GID: dm.U64(), Address: codec.DecodeAddress(dm), StartEpoch: dm.U32()}
			daemon.StartSec, daemon.StartNsec = dm.U32(), dm.U32()
			daemon.Metadata = codec.DecodeSortedStringMap(dm, codec.MaxMgrMapEntries, nil)
			if version >= 2 {
				daemon.TaskStatus = codec.DecodeSortedStringMap(dm, codec.MaxMgrMapEntries, nil)
			}
			joinChild(svc, dm)
			service.Daemons[daemonName] = daemon
		}
		service.Summary = svc.String()
		joinChild(body, svc)
		result.Services[name] = service
	}
	joinChild(d, body)
	if err := d.Done(); err != nil {
		return ServiceMap{}, err
	}
	result.Raw = bytes.Clone(raw)
	return result, nil
}
