package osd

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func TestOSDCacheOperationPreflight(t *testing.T) {
	native := map[Opcode]Request{
		CacheFlush:    {IgnoreCache: true, IgnoreOverlay: true},
		CacheTryFlush: {IgnoreCache: true, IgnoreOverlay: true, SkipRWLocks: true},
		CacheEvict:    {IgnoreCache: true, IgnoreOverlay: true, SkipRWLocks: true},
		CachePin:      {},
		CacheUnpin:    {IgnoreCache: true},
	}
	for code, r := range native {
		o := preflightConnection()
		o.client.options.EnableOSDCachePools = true
		o.features |= osdproto.FeatureCachePool
		r.Operations = []Operation{{Code: code}}
		if err := o.checkOptions(r); err != nil {
			t.Fatal("native cache flag set refused", code, err)
		}
		for name, edit := range map[string]func(*Connection, *Request){
			"default-deny":    func(o *Connection, r *Request) { o.client.options.EnableOSDCachePools = false },
			"missing-feature": func(o *Connection, r *Request) { o.features &^= osdproto.FeatureCachePool },
			"resubmit":        func(o *Connection, r *Request) { r.Resubmit = &Submission{Transaction: 1} },
			"erasure":         func(o *Connection, r *Request) { r.Placement = &Placement{Erasure: true} },
			"compound": func(o *Connection, r *Request) {
				r.Operations = append(r.Operations, Operation{Code: Stat})
			},
			"wrong-locks": func(o *Connection, r *Request) { r.SkipRWLocks = !r.SkipRWLocks },
		} {
			o, r := preflightConnection(), r
			o.client.options.EnableOSDCachePools = true
			o.features |= osdproto.FeatureCachePool
			edit(o, &r)
			if err := o.checkOptions(r); err == nil {
				t.Fatal("invalid cache request passed preflight", code, name)
			}
		}
	}
	o := preflightConnection()
	if err := o.checkOptions(Request{Operations: []Operation{{Code: Read, Length: 1}}}); err != nil {
		t.Fatal("ordinary request policy changed", err)
	}
	if err := o.checkOptions(Request{Operations: []Operation{{Code: Read, Length: 1}}, IgnoreOverlay: true}); err == nil {
		t.Fatal("IgnoreOverlay admitted outside a cache operation")
	}
}

func TestOSDCacheOperationRefusesBeforeSlotMonitorAndIdentity(t *testing.T) {
	edits := map[string]func(*Connection, *Request){
		"default-deny":    func(o *Connection, r *Request) { o.client.options.EnableOSDCachePools = false },
		"missing-feature": func(o *Connection, r *Request) { o.features &^= osdproto.FeatureCachePool },
		"pin-without-feature": func(o *Connection, r *Request) {
			r.Operations[0].Code = CachePin
			r.IgnoreCache, r.IgnoreOverlay = false, false
			o.features &^= osdproto.FeatureCachePool
		},
		"no-overlay": func(o *Connection, r *Request) { r.IgnoreOverlay = false },
		"skip-locks": func(o *Connection, r *Request) { r.SkipRWLocks = true },
		"compound": func(o *Connection, r *Request) {
			r.Operations = append(r.Operations, Operation{Code: Stat})
		},
		"resubmit":        func(o *Connection, r *Request) { r.Resubmit = &Submission{Transaction: 1} },
		"retry":           func(o *Connection, r *Request) { r.RetryAttempt = 1 },
		"snapshot":        func(o *Connection, r *Request) { r.ReadSnapshot = 1 },
		"opflags":         func(o *Connection, r *Request) { r.Operations[0].Flags = FailOK },
		"extent":          func(o *Connection, r *Request) { r.Operations[0].Length = 1 },
		"input":           func(o *Connection, r *Request) { r.Operations[0].Data = []byte{1} },
		"xattr":           func(o *Connection, r *Request) { r.Operations[0].Xattr.Name = "k" },
		"overlay-on-read": func(o *Connection, r *Request) { r.Operations[0] = Operation{Code: Read, Length: 1} },
	}
	for _, profile := range []control.OSDProfile{control.OSDProfileObjectHash, control.OSDProfileReplicatedPG, control.OSDProfileReplicatedPGReplyV8, control.OSDProfileReplicatedPGRequestV9ReplyV8} {
		for name, edit := range edits {
			t.Run(profileName(profile)+"/"+name, func(t *testing.T) {
				o := cachePreflightConnection(profile)
				// A foreign owner occupies the sole slot; MON and writer are unstarted.
				o.client.core.Calls = make(chan struct{}, 1)
				o.client.core.Calls <- struct{}{}
				r := Request{IgnoreCache: true, IgnoreOverlay: true, MapEpoch: 17, Object: Object{Pool: 7, Name: "object"}, Operations: []Operation{{Code: CacheFlush}}}
				if profile.ReplicatedPG() {
					r.Placement = &Placement{PG: PG{Pool: 7, Seed: 3}, Primary: o.target.ID}
				}
				edit(o, &r)
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				result, err := o.Request(ctx, r)
				if err == nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || result.Submission.Transaction != 0 || o.client.osdConns().next.Load() != 0 || len(o.client.core.Calls) != 1 {
					t.Fatal("invalid cache operation passed local preflight", err, result.Submission.Transaction, o.client.osdConns().next.Load(), len(o.client.core.Calls))
				}
			})
		}
	}
}
