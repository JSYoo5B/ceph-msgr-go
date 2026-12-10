package msgr

import (
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"math"
	"strings"
)

// DecodeMonMgrReport reads a received MMonMgrReport 3/1 at the MON: the
// fields EncodeMonMgrReport writes, health checks and progress events in
// strictly ascending key order. ServiceMap and Digest (the data segment)
// are delivered as the MGR wrote them and alias m; the library does not
// decode them (a stock MON decodes the digest only when it applies the
// report, which is the consumer's decision).
func DecodeMonMgrReport(m message.Message, limit uint32) (r MonMgrReport, err error) {
	defer monWrap("MMonMgrReport", &err)
	d, err := monDecoder(m, MonMgrReportMessage, 3, 1, false, true, limit)
	if err != nil {
		return r, err
	}
	decodeMonPaxos(d)
	v, checks := d.Struct(1)
	n := checks.Count(4+6, maxMonEntries)
	for i := 0; i < n && checks.Err() == nil; i++ {
		c := HealthCheck{Code: checks.String()}
		cv, h := checks.Struct(2)
		c.Severity = h.U8()
		c.Summary = h.String()
		c.Detail = decodeStrings(h, maxMonEntries)
		if cv >= 2 {
			c.Count = int64(h.U64())
		}
		end(checks, cv, 2, h)
		if c.Severity > HealthOK || (i > 0 && c.Code <= r.HealthChecks[i-1].Code) {
			checks.Fail(fmt.Errorf("%w: health check out of order or severity unknown", ErrFrame))
		}
		r.HealthChecks = append(r.HealthChecks, c)
	}
	end(d, v, 1, checks)
	r.ServiceMap = d.Bytes()
	n = d.Count(4+6, maxMonEntries)
	for i := 0; i < n && d.Err() == nil; i++ {
		p := ProgressEvent{ID: d.String()}
		pv, e := d.Struct(2)
		p.Message = e.String()
		p.Progress = math.Float32frombits(e.U32())
		if pv >= 2 {
			p.AddToStatus = e.Bool()
		}
		end(d, pv, 2, e)
		if i > 0 && strings.Compare(p.ID, r.Progress[i-1].ID) <= 0 {
			d.Fail(fmt.Errorf("%w: progress events out of order", ErrFrame))
		}
		r.Progress = append(r.Progress, p)
	}
	r.GlobalID = d.U64()
	r.Digest = m.Data
	return r, monDone(d)
}
