package osd

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func TestOSDIgnoreCacheRefusesBeforeSlotMonitorAndIdentity(t *testing.T) {
	edits := map[string]func(*Connection, *Request){
		"erasure": func(o *Connection, r *Request) {
			if r.Placement == nil {
				r.Placement = &Placement{PG: PG{Pool: 7, Seed: 3}, Primary: o.target.ID}
			}
			r.Placement.Erasure = true
		},
		"default-deny":    func(o *Connection, r *Request) { o.client.options.EnableOSDCachePools = false },
		"missing-feature": func(o *Connection, r *Request) { o.features &^= osdproto.FeatureCachePool },
		"compound": func(o *Connection, r *Request) {
			r.Operations = append(r.Operations, Operation{Code: Stat})
		},
		"opcode":        func(o *Connection, r *Request) { r.Operations[0] = Operation{Code: Append, Length: 1, Data: []byte{1}} },
		"snapshot":      func(o *Connection, r *Request) { r.ReadSnapshot = 1 },
		"snap-context":  func(o *Connection, r *Request) { r.SnapContext = SnapContext{Sequence: 1, Snapshots: []uint64{1}} },
		"snap-seq":      func(o *Connection, r *Request) { r.SnapContext.Sequence = 1 },
		"order-snap":    func(o *Connection, r *Request) { r.OrderSnapshots = true },
		"retry":         func(o *Connection, r *Request) { r.RetryAttempt = 1 },
		"resubmit":      func(o *Connection, r *Request) { r.Resubmit = &Submission{Transaction: 1} },
		"balance":       func(o *Connection, r *Request) { r.BalanceReads = true },
		"localize":      func(o *Connection, r *Request) { r.LocalizeReads = true },
		"skip-locks":    func(o *Connection, r *Request) { r.SkipRWLocks = true },
		"redirect":      func(o *Connection, r *Request) { r.IgnoreRedirect = true },
		"rw-order":      func(o *Connection, r *Request) { r.OrderReadsWrites = true },
		"opflags":       func(o *Connection, r *Request) { r.Operations[0].Flags = FadviseNoCache },
		"truncate-size": func(o *Connection, r *Request) { r.Operations[0].TruncateSize, r.Operations[0].TruncateSequence = 1, 1 },
		"truncate-seq":  func(o *Connection, r *Request) { r.Operations[0].TruncateSequence = 1 },
	}
	for _, profile := range []control.OSDProfile{control.OSDProfileObjectHash, control.OSDProfileReplicatedPG, control.OSDProfileReplicatedPGReplyV8, control.OSDProfileReplicatedPGRequestV9ReplyV8} {
		for name, edit := range edits {
			if name == "erasure" && !profile.ReplicatedPG() {
				continue
			}
			t.Run(profileName(profile)+"/"+name, func(t *testing.T) {
				o := cachePreflightConnection(profile)
				r := Request{IgnoreCache: true, MapEpoch: 17, Object: Object{Pool: 7, Name: "object"}, Operations: []Operation{{Code: Read, Length: 2}}}
				if profile.ReplicatedPG() {
					r.Placement = &Placement{PG: PG{Pool: 7, Seed: 3}, Primary: o.target.ID}
				}
				if name == "snap-context" || name == "snap-seq" || name == "order-snap" {
					r.Operations = []Operation{{Code: Delete}}
				}
				want := error(osdproto.ErrRequest)
				if name == "opcode" {
					want = cephosd.ErrOperation
				}
				if name == "default-deny" {
					want = ceph.ErrFeatures
				}
				if name == "missing-feature" {
					want = osdproto.ErrFeatures
				}
				requirePreflightRefusal(t, o, r, func(r *Request) { edit(o, r) }, want)
			})
		}
	}
}

func cachePreflightConnection(profile control.OSDProfile) *Connection {
	o := backoffUnitConnection()
	o.client.options.OSDProfile = profile
	o.client.options.EnableOSDCachePools = true
	o.features = nativeReplyV8Connection(profile).features | osdproto.FeatureCachePool
	if profile.RequestV9() {
		o.features = nativeReplyV8Connection(control.OSDProfileReplicatedPGReplyV8).features | 1<<49 | osdproto.FeatureCachePool
	}
	return o
}

func TestOSDIgnoreCacheExplicitScopeAndOrdinaryRequests(t *testing.T) {
	o := preflightConnection()
	o.client.options.EnableOSDCachePools = true
	o.features |= osdproto.FeatureCachePool
	for _, code := range []Opcode{Stat, Read, WriteFull, Delete} {
		r := Request{IgnoreCache: true, Operations: []Operation{{Code: code}}, ReadSnapshot: cephosd.NoSnap}
		if code == Read {
			r.Operations[0].Length = 1
		}
		if err := o.checkOptions(r); err != nil {
			t.Fatal("supported head operation refused", code, err)
		}
		r.Placement = &Placement{Erasure: true}
		if err := o.checkOptions(r); !errors.Is(err, osdproto.ErrRequest) {
			t.Fatal("EC bypass", err)
		}
		r.IgnoreCache = false
		if err := o.checkOptions(r); err != nil {
			t.Fatal("ordinary EC request policy changed", err)
		}
	}
	o.client.options.EnableOSDCachePools = false
	o.features &^= osdproto.FeatureCachePool
	if err := o.checkOptions(Request{Operations: []Operation{{Code: Append, Length: 1, Data: []byte{1}}}, RetryAttempt: 1}); err != nil {
		t.Fatal("ordinary request validation changed", err)
	}
}

// Real Dial/Open/private MON admission against authenticated synthetic peers
// checks public plumbing, strict reply selection and uncertain mutation policy.
