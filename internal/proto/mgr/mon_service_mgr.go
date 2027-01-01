package mgr

import (
	"fmt"
	"math"
	"strings"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// DecodeMonMgrReport reads a received MMonMgrReport 3/1 at the MON: the
// fields EncodeMonMgrReport writes, health checks and progress events in
// strictly ascending key order. ServiceMap and Digest (the data segment)
// are delivered as the MGR wrote them and alias m; the library does not
// decode them (a stock MON decodes the digest only when it applies the
// report, which is the consumer's decision).
func DecodeMonMgrReport(m message.Message, limit uint32) (r cephmgr.MonMgrReport, err error) {
	defer codec.AbortDecode("MMonMgrReport", &r, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonMgrReportMessage, Version: 3, Compat: 1, Data: true}, limit)
	if err != nil {
		return r, err
	}
	codec.DecodePaxos(d)
	v, checks := d.Struct(1)
	n := checks.Count(4+6, codec.MaxMonEntries)
	for i := 0; i < n && checks.Err() == nil; i++ {
		c := cephmgr.HealthCheck{Code: checks.String()}
		cv, h := checks.Struct(2)
		c.Severity = h.U8()
		c.Summary = h.String()
		c.Detail = codec.DecodeStrings(h, codec.MaxMonEntries)
		if cv >= 2 {
			c.Count = int64(h.U64())
		}
		codec.End(checks, cv, 2, h)
		if c.Severity > cephmgr.HealthOK || (i > 0 && c.Code <= r.HealthChecks[i-1].Code) {
			checks.Fail(fmt.Errorf("%w: health check out of order or severity unknown", message.ErrFrame))
		}
		r.HealthChecks = append(r.HealthChecks, c)
	}
	codec.End(d, v, 1, checks)
	r.ServiceMap = d.Bytes()
	n = d.Count(4+6, codec.MaxMonEntries)
	for i := 0; i < n && d.Err() == nil; i++ {
		p := cephmgr.ProgressEvent{ID: d.String()}
		pv, e := d.Struct(2)
		p.Message = e.String()
		p.Progress = math.Float32frombits(e.U32())
		if pv >= 2 {
			p.AddToStatus = e.Bool()
		}
		codec.End(d, pv, 2, e)
		if i > 0 && strings.Compare(p.ID, r.Progress[i-1].ID) <= 0 {
			d.Fail(fmt.Errorf("%w: progress events out of order", message.ErrFrame))
		}
		r.Progress = append(r.Progress, p)
	}
	r.GlobalID = d.U64()
	r.Digest = m.Data
	return r, d.Done()
}
