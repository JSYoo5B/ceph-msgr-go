package osd

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

func TestReplyValidationPaths(t *testing.T) {
	read := compoundRead(4, 8)
	stat := Operation{Code: ceph.OSDOpStat}
	checksum := compoundChecksumOperation()
	sparse := compoundSparse(16, 8)
	for _, tc := range []struct {
		name  string
		ops   []Operation
		reply func([]Operation) Reply
	}{
		{"extent", []Operation{read, stat}, compoundChecksumReply},
		{"specialized", []Operation{checksum}, compoundChecksumReply},
		{"checksum", []Operation{read, stat, checksum}, compoundChecksumReply},
		{"sparse", []Operation{read, sparse}, sparseReadCompoundReply},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := sparseReadCompoundRequest(tc.ops)
			req.Hash = 3
			prepared, err := PrepareRequest(RoutedRequest{Request: req}, featureObjectLocator|featurePGID64, 0, 6)
			if err != nil {
				t.Fatal(err)
			}
			r := tc.reply(tc.ops)
			r.Object, r.PG = req.Object, PG{Pool: uint64(req.Locator.Pool), Seed: req.Hash}
			check := func(name string, redirect, valid bool, want error) {
				t.Helper()
				a, b := ValidateReply(req, r, redirect), prepared.ValidateReply(r, redirect)
				if (a == nil) != valid || (b == nil) != valid || want != nil && (!errors.Is(a, want) || !errors.Is(b, want)) {
					t.Fatalf("%s: direct %v, prepared %v", name, a, b)
				}
			}
			check("complete", false, true, nil)
			check("redirect with output", true, false, errFailedOutput)
			r.PG.Seed++
			check("wrong PG", false, false, nil)
			r.PG.Seed--
			first := &r.Operations[0]
			if first.Code == ceph.OSDOpRead {
				first.Data, first.PayloadLength = first.Data[:2], 2
				check("proxied read", false, true, nil)
				first.Length = 2
				check("short read", false, true, nil)
				first.Length = 3
				check("inconsistent read", false, false, nil)
				first.Length = 2
			}
			if len(tc.ops) > 1 && tc.ops[1].Code == ceph.OSDOpStat {
				saved := r.Operations[1]
				r.Operations[1].Data, r.Operations[1].PayloadLength = saved.Data[:15], 15
				check("short stat", false, false, nil)
				r.Operations[1] = saved
			}
			last := &r.Operations[len(r.Operations)-1]
			switch last.Code {
			case ceph.OSDOpChecksum:
				last.Checksum.ChunkSize++
			case ceph.OSDOpSparseRead:
				last.Offset++
			case ceph.OSDOpStat:
				last.Offset++
			}
			check("invalid output or union", false, false, nil)
		})
	}
}
