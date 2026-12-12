package osd

import (
	"context"
	"errors"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"testing"
	"time"
)

// An erasure-coded placement's vector of an extent read beside an operation
// with output is refused before shared admission and before a transaction ID
// is taken; the same vector on a replicated placement, and EC vectors of
// extent reads with output-free guards or of outputs without an extent read,
// pass this check.
func TestOSDErasureReexecutedVectorRefusedBeforeAdmission(t *testing.T) {
	read := Operation{Code: Read, Length: 8}
	call := Operation{Code: Call, Class: ClassInput{Class: "hello", Method: "say_hello", Mode: CallRead, MaxOutputBytes: 64}}
	refused := map[string][]Operation{
		"read-stat":       {read, {Code: Stat}},
		"stat-read":       {{Code: Stat}, read},
		"getxattrs-read":  {{Code: GetXattrs, Xattr: XattrInput{MaxOutputBytes: 64}}, read},
		"cmpext-getxattr": {{Code: CompareExtent, Offset: 4, Length: 1, Data: []byte{1}}, {Code: GetXattr, Xattr: XattrInput{Name: "a", MaxOutputBytes: 64}}},
		"read-omap-keys":  {read, {Code: GetOmapKeys, Omap: cephosd.OmapInput{MaxEntries: 2, MaxOutputBytes: 64}}},
		"read-call":       {read, call},
	}
	admitted := map[string][]Operation{
		"read-cmpxattr": {read, {Code: CompareXattr, Xattr: XattrInput{Name: "a", Comparison: XattrEqual, Mode: XattrString}, Data: []byte("v")}},
		"assert-read":   {{Code: AssertVersion, Version: 9}, read},
		"stat-call":     {{Code: Stat}, call},
		"read":          {read},
	}
	request := func(ops []Operation, erasure bool) Request {
		r := osdValidationRequest()
		r.Object.Key = ""
		r.Operations = ops
		r.Placement = &Placement{PG: PG{Pool: 7, Seed: 1}, Primary: 3, Erasure: erasure}
		return r
	}
	for name, ops := range refused {
		t.Run(name, func(t *testing.T) {
			o := backoffUnitConnection()
			o.client.core.Calls = make(chan struct{}, 1)
			o.client.core.Calls <- struct{}{}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			got, err := o.Request(ctx, request(ops, true))
			var unknown *messenger.OutcomeUnknownError
			if !errors.Is(err, cephosd.ErrOperation) || errors.As(err, &unknown) || got.Submission != (Submission{}) || o.client.osdConns().next.Load() != 0 || len(o.client.core.Calls) != 1 {
				t.Fatal("an EC re-executed vector consumed shared admission or identity", got, err)
			}
			if err := o.validateErasureReexecution(request(ops, false)); err != nil {
				t.Fatal("the replicated vector refused", err)
			}
		})
	}
	o := backoffUnitConnection()
	for name, ops := range admitted {
		if err := o.validateErasureReexecution(request(ops, true)); err != nil {
			t.Fatal("an admitted EC vector refused", name, err)
		}
	}
}
