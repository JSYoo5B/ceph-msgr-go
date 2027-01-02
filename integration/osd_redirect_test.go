package integration_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// SET_REDIRECT makes an object a manifest pointing at another pool's object:
// the OSD truncates it and serves its reads from the target, for the Go and
// the native client alike. UNSET_MANIFEST makes it a plain (now empty) object
// again. Refusals are the known codes of PrimaryLogPG.
//
// A proxied read's reply echoes the requested length with a shorter payload,
// which the read validator accepts. IGNORE_REDIRECT reads the manifest
// object's own empty data; RWORDERED and SKIPRWLOCKS reads still follow the
// redirect, and SKIPRWLOCKS on a write is refused locally. WRITEFULL, APPEND,
// SETXATTR, DELETE and OMAP SETVALS sent to the redirected object are proxied
// to the target with ONDISK, observed natively on the target. Known refusals:
// redirect of an absent object -2, of an object to itself -22, UNSET_MANIFEST
// on a plain object -95; a target without osd.SetRedirect or the reverse is
// refused before submission.
//
// Direct reads provide the expected bytes for proxied xattrs, sparse reads,
// checksums and class calls. Resent mutations must reproduce the first
// version and output. Failed GETXATTRS keeps an empty map even with FailOK,
// and an oversized GETXATTR keeps its value length after output is cleared.
//
// Not verified: other write opcodes through a redirect, reference-counted
// redirects, and dedup pools.
//
//scenario:covers CLIENT to OSD
func TestCephOSDRedirectIntegration(t *testing.T) {
	c, _, base, _ := profileFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	pools := createOwnedPools(t, ctx, base, 1, 2)
	target := []byte("redirect target bytes!\x00\xff") // a multiple of the 8-byte checksum chunk
	poolSeed(t, ctx, 2, "redirect-target", "", target, []nativeXattrEntry{{Name: []byte("probe"), Value: []byte("value")}})
	targetState := poolObserve(t, ctx, 2, "redirect-target", "", "")
	poolSeed(t, ctx, 1, "redirected", "", []byte("original bytes"), nil)
	poolSeed(t, ctx, 1, "plain", "", []byte("plain"), nil)
	connections := map[int32]*osd.Connection{}
	defer func() {
		for _, o := range connections {
			_ = o.Close()
		}
	}()
	send := func(object string, op osd.Operation) (osd.Reply, error) {
		route := poolPlace(t, ctx, 1, object, "")
		if connections[route.ID] == nil {
			connections[route.ID] = mutationConnection(t, c, ctx, route)
		}
		r := pools.request(route, op)
		if op.Code != osd.Read {
			r.ModificationTime = osd.Time{Seconds: 1700007000}
		}
		return connections[route.ID].Request(ctx, r)
	}
	redirect := func(name string) osd.Operation {
		return osd.Operation{Code: osd.SetRedirect, Redirect: osd.RedirectInput{TargetPool: pools.ids[2], TargetName: name, TargetVersion: targetState.Version}}
	}
	read := osd.Operation{Code: osd.Read, Length: 4096}

	reply, err := send("redirected", redirect("redirect-target"))
	if err != nil || reply.Flags&cephosd.FlagOnDisk == 0 {
		t.Fatal("set redirect", err)
	}
	got, err := send("redirected", read)
	if err != nil || !bytes.Equal(got.Operations[0].Data, target) {
		t.Fatalf("Go read through the redirect: err=%v code=%d flags=%#x", err, got.Code, got.Flags)
	}
	if n := poolObserve(t, ctx, 1, "redirected", "", ""); n.Code != 0 || !bytes.Equal(n.Data, target) {
		t.Fatalf("native read through the redirect: code %d %q", n.Code, n.Data)
	}
	if n := poolObserve(t, ctx, 2, "redirect-target", "", ""); !bytes.Equal(n.Data, target) || n.Version != targetState.Version {
		t.Fatal("the target changed")
	}
	// A proxied reply keeps the request's lengths in every operation union;
	// the same vector sent to the target itself is the control.
	getxattr := osd.Operation{Code: osd.GetXattr, Xattr: osd.XattrInput{Name: "probe", MaxOutputBytes: 64}}
	sparse := osd.Operation{Code: osd.SparseRead, Length: 4096, SparseRead: osd.SparseReadInput{MaxOutputBytes: 8192}}
	for name, ops := range map[string][]osd.Operation{
		"GETXATTR":          {getxattr},
		"STAT and GETXATTR": {{Code: osd.Stat}, getxattr},
		"SPARSE_READ":       {sparse},
		"sparse compound":   {sparse, read},
		"CHECKSUM":          {{Code: osd.Checksum, Length: 4096, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumCRC32C, ChunkSize: 8}}},
		"whole CHECKSUM":    {{Code: osd.Checksum, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumCRC32C, WholeObject: true}}},
		"CALL":              {compoundCallOp(osd.CallRead, "hello", "say_hello", nil)},
	} {
		at := func(slot int, object string) osd.Reply {
			route := poolPlace(t, ctx, slot, object, "")
			if connections[route.ID] == nil {
				connections[route.ID] = mutationConnection(t, c, ctx, route)
			}
			r := pools.request(route, ops...)
			reply, err := connections[route.ID].Request(ctx, r)
			if err != nil {
				t.Fatalf("%s at %s: %v", name, object, err)
			}
			return reply
		}
		direct, proxied := at(2, "redirect-target"), at(1, "redirected")
		for i, op := range ops {
			got := proxied.Operations[i]
			if got.Length != op.Length || got.Xattr.ValueLength != 0 || got.Class.OutputLength != 0 {
				t.Fatalf("%s operation %d did not echo the request lengths: %+v", name, i, got)
			}
			if len(direct.Operations[i].Data) == 0 || !bytes.Equal(direct.Operations[i].Data, proxied.Operations[i].Data) {
				t.Fatalf("%s operation %d: direct %x, proxied %x", name, i, direct.Operations[i].Data, proxied.Operations[i].Data)
			}
		}
	}
	// IGNORE_REDIRECT serves the manifest object itself (truncated, empty);
	// RWORDERED changes nothing visible.
	flagged := func(edit func(*osd.Request)) []byte {
		route := poolPlace(t, ctx, 1, "redirected", "")
		r := pools.request(route, read)
		edit(&r)
		reply, err := connections[route.ID].Request(ctx, r)
		if err != nil {
			t.Fatal("flagged read", err)
		}
		return reply.Operations[0].Data
	}
	if got := flagged(func(r *osd.Request) { r.IgnoreRedirect = true }); len(got) != 0 {
		t.Fatalf("IGNORE_REDIRECT still followed the redirect: %q", got)
	}
	if got := flagged(func(r *osd.Request) { r.OrderReadsWrites = true }); !bytes.Equal(got, target) {
		t.Fatalf("RWORDERED read differs: %q", got)
	}
	if got := flagged(func(r *osd.Request) { r.SkipRWLocks = true }); !bytes.Equal(got, target) {
		t.Fatalf("SKIPRWLOCKS read differs: %q", got)
	}

	written := []byte("written through the redirect")
	wreply, werr := send("redirected", osd.Operation{Code: osd.WriteFull, Length: uint64(len(written)), Data: written})
	tgt := poolObserve(t, ctx, 2, "redirect-target", "", "")
	src := poolObserve(t, ctx, 1, "redirected", "", "")
	// The OSD proxies the write to the target: the target changes and the
	// redirect keeps reading it.
	if werr != nil || wreply.Flags&cephosd.FlagOnDisk == 0 || !bytes.Equal(tgt.Data, written) || !bytes.Equal(src.Data, written) {
		t.Fatalf("write through the redirect: err=%v target %q redirected %q", werr, tgt.Data, src.Data)
	}
	// Other writes are proxied too: an APPEND and a SETXATTR land on the
	// target, which native observation reads directly.
	tail := []byte("+appended")
	for _, op := range []osd.Operation{
		{Code: osd.Append, Length: uint64(len(tail)), Data: tail},
		{Code: osd.SetXattr, Xattr: osd.XattrInput{Name: "via-redirect"}, Data: []byte("proxied")},
	} {
		if r, err := send("redirected", op); err != nil || r.Flags&cephosd.FlagOnDisk == 0 {
			t.Fatalf("opcode %#x through the redirect: %v", op.Code, err)
		}
	}
	tgt = poolObserve(t, ctx, 2, "redirect-target", "", "")
	if want := append(bytes.Clone(written), tail...); !bytes.Equal(tgt.Data, want) || xattrInventory(tgt)["via-redirect"] != "proxied" {
		t.Fatalf("target after APPEND and SETXATTR through the redirect: %q %v", tgt.Data, xattrInventory(tgt))
	}
	if got, err := send("redirected", read); err != nil || !bytes.Equal(got.Operations[0].Data, tgt.Data) {
		t.Fatal("read through the redirect after the proxied writes", err)
	}
	checkProxiedOmap := func() {
		t.Helper()
		// An OMAP write is proxied too; the target's OMAP, read directly in pool 2
		// (not through the redirect), holds the new value.
		omapValue := []byte("omap through the redirect")
		if r, err := send("redirected", osd.Operation{Code: osd.SetOmapValues, Omap: cephosd.OmapInput{Entries: []cephosd.OmapEntry{{Key: "via-redirect", Value: omapValue}}}}); err != nil || r.Flags&cephosd.FlagOnDisk == 0 {
			t.Fatal("OMAP write through the redirect", err)
		}
		direct := poolPlace(t, ctx, 2, "redirect-target", "")
		if connections[direct.ID] == nil {
			connections[direct.ID] = mutationConnection(t, c, ctx, direct)
		}
		omap, err := connections[direct.ID].Request(ctx, pools.request(direct, osd.Operation{Code: osd.GetOmapValuesByKeys, Omap: cephosd.OmapInput{Keys: []string{"via-redirect"}, MaxOutputBytes: 4096}}))
		if err != nil || len(omap.Operations) != 1 || !bytes.Contains(omap.Operations[0].Data, omapValue) {
			t.Fatal("the target's OMAP lacks the proxied value", err)
		}
	}
	checkProxiedOmap()

	if _, err := send("redirected", osd.Operation{Code: osd.UnsetManifest}); err != nil {
		t.Fatal("unset manifest", err)
	}
	got, err = send("redirected", read)
	if err != nil || len(got.Operations[0].Data) != 0 {
		t.Fatalf("read after unset: %q %v", got.Operations[0].Data, err)
	}
	if n := poolObserve(t, ctx, 1, "redirected", "", ""); n.Code != 0 || len(n.Data) != 0 {
		t.Fatalf("native object after unset: code %d %q", n.Code, n.Data)
	}

	var server *osd.Error
	var unknown *messenger.OutcomeUnknownError
	checkRejectedRedirects := func() {
		t.Helper()
		for name, tc := range map[string]struct {
			object string
			op     osd.Operation
			code   int32
		}{
			"redirect of an absent object": {object: "redirect-absent", op: redirect("redirect-target"), code: -2},
			"unset on a plain object":      {object: "plain", op: osd.Operation{Code: osd.UnsetManifest}, code: -95},
		} {
			if _, err := send(tc.object, tc.op); !errors.As(err, &server) || errors.As(err, &unknown) || server.Code != tc.code {
				t.Fatal(name, "expected a known refusal", tc.code, err)
			}
		}
		self := osd.Operation{Code: osd.SetRedirect, Redirect: osd.RedirectInput{TargetPool: pools.ids[1], TargetName: "plain"}}
		if _, err := send("plain", self); !errors.As(err, &server) || errors.As(err, &unknown) || server.Code != -22 {
			t.Fatal("a self redirect must be a known -EINVAL", err)
		}
	}
	checkRejectedRedirects()

	checkDuplicateReplies := func() {
		t.Helper()
		// A duplicate reply returns the recorded codes and output with the
		// request's unions; the first reply is the control.
		poolSeed(t, ctx, 1, "resent", "", []byte("resent"), []nativeXattrEntry{{Name: []byte("probe"), Value: []byte("value")}, {Name: []byte("long"), Value: bytes.Repeat([]byte("x"), 100)}})
		setxattr := osd.Operation{Code: osd.SetXattr, Xattr: osd.XattrInput{Name: "written"}, Data: []byte("w")}
		vector := func(object string, ops ...osd.Operation) (*osd.Connection, osd.Request) {
			route := poolPlace(t, ctx, 1, object, "")
			if connections[route.ID] == nil {
				connections[route.ID] = mutationConnection(t, c, ctx, route)
			}
			r := pools.request(route, ops...)
			r.ModificationTime = osd.Time{Seconds: 1700007002}
			return connections[route.ID], r
		}
		for name, ops := range map[string][]osd.Operation{
			"GETXATTR": {getxattr, setxattr},
			"CALL":     {compoundCallOp(osd.CallWrite, "hello", "write_return_data", nil)},
		} {
			o, r := vector("resent", ops...)
			first, err := o.Request(ctx, r)
			if err != nil || len(first.Operations[0].Data) == 0 {
				t.Fatal(name, "before the resend", err)
			}
			r.Resubmit, r.RetryAttempt = &first.Submission, 1
			again, err := o.Request(ctx, r)
			if err != nil || again.UserVersion != first.UserVersion || again.Code != first.Code || again.Operations[0].Class.OutputLength != 0 || again.Operations[0].Xattr.ValueLength != 0 || !bytes.Equal(again.Operations[0].Data, first.Operations[0].Data) {
				t.Fatal(name, "duplicate reply differs", err, again.Code, again.UserVersion, first.UserVersion)
			}
		}
		// GETXATTRS encodes an empty map even when it fails, and a write reply
		// above osd_max_write_op_reply_len is refused with the length kept.
		getxattrs := osd.Operation{Code: osd.GetXattrs, Xattr: osd.XattrInput{MaxOutputBytes: 4096}}
		optional := getxattrs
		optional.Flags = osd.FailOK
		create := osd.Operation{Code: osd.WriteFull, Length: 7, Data: []byte("created")}
		long := osd.Operation{Code: osd.GetXattr, Xattr: osd.XattrInput{Name: "long", MaxOutputBytes: 64}}
		for name, tc := range map[string]struct {
			object string
			ops    []osd.Operation
			code   int32
		}{
			"GETXATTRS of an absent object": {object: "xattrs-absent", ops: []osd.Operation{getxattrs, create}, code: -2},
			"oversized GETXATTR":            {object: "resent", ops: []osd.Operation{long, setxattr}, code: -75},
		} {
			o, r := vector(tc.object, tc.ops...)
			reply, err := o.Request(ctx, r)
			if !errors.As(err, &server) || errors.As(err, &unknown) || server.Code != tc.code {
				t.Fatal(name, "expected a known refusal", tc.code, err)
			}
			first := reply.Operations[0]
			if first.Result != tc.code || tc.code == -2 && !bytes.Equal(first.Data, make([]byte, 4)) || tc.code == -75 && (first.Xattr.ValueLength != 100 || len(first.Data) != 0) {
				t.Fatal(name, "unexpected failure output", first)
			}
		}
		o, r := vector("xattrs-optional", optional, create)
		if reply, err := o.Request(ctx, r); err != nil || reply.Operations[0].Result != -2 || !bytes.Equal(reply.Operations[0].Data, make([]byte, 4)) {
			t.Fatal("write after an optional GETXATTRS", err)
		}
		if n := poolObserve(t, ctx, 1, "xattrs-optional", "", ""); n.Code != 0 || !bytes.Equal(n.Data, create.Data) {
			t.Fatal("the write after an optional GETXATTRS is missing", n.Code)
		}
	}
	checkDuplicateReplies()

	checkLocalRefusals := func() {
		t.Helper()
		// SKIPRWLOCKS on a writing vector is refused locally.
		{
			route := poolPlace(t, ctx, 1, "plain", "")
			w := pools.request(route, osd.Operation{Code: osd.WriteFull, Length: 1, Data: []byte{1}})
			w.ModificationTime, w.SkipRWLocks = osd.Time{Seconds: 1700007001}, true
			if reply, err := connections[route.ID].Request(ctx, w); !localOSDRefusal(reply, err, cephosd.ErrRequest) {
				t.Fatal("SKIPRWLOCKS on a write was submitted", err)
			}
		}
		// Local refusals: a target without the opcode, and an empty SetRedirect.
		for _, op := range []osd.Operation{{Code: osd.Read, Length: 1, Redirect: osd.RedirectInput{TargetName: "x"}}, {Code: osd.SetRedirect}} {
			if reply, err := send("plain", op); !localOSDRefusal(reply, err, cephosd.ErrRequest) {
				t.Fatal("a malformed redirect was submitted", op.Code, err)
			}
		}
	}
	checkLocalRefusals()

	checkProxiedDelete := func() {
		t.Helper()
		// DELETE of a redirected object is proxied like the other writes: the
		// target goes away and the manifest object stays. IGNORE_REDIRECT probes
		// the manifest object itself; native observation of pool 2 shows the target.
		poolSeed(t, ctx, 2, "doomed-target", "", []byte("doomed target"), nil)
		doomedTarget := poolObserve(t, ctx, 2, "doomed-target", "", "")
		poolSeed(t, ctx, 1, "doomed", "", []byte("doomed"), nil)
		if _, err := send("doomed", osd.Operation{Code: osd.SetRedirect, Redirect: osd.RedirectInput{TargetPool: pools.ids[2], TargetName: "doomed-target", TargetVersion: doomedTarget.Version}}); err != nil {
			t.Fatal("set the second redirect", err)
		}
		if reply, err := send("doomed", osd.Operation{Code: osd.Delete}); err != nil || reply.Flags&cephosd.FlagOnDisk == 0 {
			t.Fatal("delete of a redirected object", err)
		}
		route := poolPlace(t, ctx, 1, "doomed", "")
		probe := pools.request(route, osd.Operation{Code: osd.Stat})
		probe.IgnoreRedirect = true
		_, probeErr := connections[route.ID].Request(ctx, probe)
		if probeErr != nil {
			t.Fatal("the manifest object did not survive the proxied delete", probeErr)
		}
		if after := poolObserve(t, ctx, 2, "doomed-target", "", ""); after.Code != -2 {
			t.Fatal("the redirect target survived the proxied delete", after.Code)
		}
	}
	checkProxiedDelete()

}
