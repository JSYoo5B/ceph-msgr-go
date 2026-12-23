package integration_test

import (
	"bytes"
	"context"
	"errors"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"strings"
	"testing"
	"time"
)

// A pool over its object quota is flagged full_quota. Writes without a full
// flag are never answered; FULL_TRY gets the server's -EDQUOT with no effect;
// FULL_FORCE proceeds. Native observation checks every outcome independently.
// The unanswered default write ends as an unknown outcome with no native
// object, which is why callers need FULL_TRY. -122 is the signed Linux code
// the server sends and is kept raw, not translated to a host errno. Both
// flags together, or a flag on a read vector, are refused before submission.
// Not verified: FULL_FORCE on the MDS path or EC pools.
//
//scenario:covers CLIENT to OSD
//fixture:shareable sets a quota on its owned pool only; checked owned-pool cleanup removes the pool and restores the config it changed
func TestCephOSDFullPoolFlagsIntegration(t *testing.T) {
	fixture := osdFixture
	if isReplicatedPGFixtureProfile() {
		fixture = replicatedPGFixture
	}
	c, _, base, _ := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 420*time.Second)
	defer cancel()
	pools := createOwnedPools(t, ctx, base, 1)
	for _, name := range []string{"full-a", "full-b", "full-c"} {
		poolSeed(t, ctx, 1, name, "", []byte("seed-"+name), nil)
	}
	nativePool(t, ctx, "quota", map[string]any{"slot": 1, "max_objects": 2})
	deadline := time.Now().Add(240 * time.Second)
	for {
		info := nativePool(t, ctx, "poolinfo", map[string]any{"slot": 1})
		if strings.Contains(info.FlagNames, "full_quota") {
			break
		}
		if !pollAgain(deadline, 3*time.Second) {
			t.Fatal("pool never reached full_quota", info.FlagNames)
		}
	}
	connections := map[int32]*osd.Connection{}
	defer func() {
		for _, connection := range connections {
			_ = connection.Close()
		}
	}()
	send := func(timeout time.Duration, object string, configure func(*osd.Request), ops ...osd.Operation) (osd.Reply, error) {
		route := poolPlace(t, ctx, 1, object, "")
		if connections[route.ID] == nil {
			connections[route.ID] = mutationConnection(t, c, ctx, route)
		}
		r := pools.request(route, ops...)
		r.ModificationTime = osd.Time{Seconds: 1700000800}
		if configure != nil {
			configure(&r)
		}
		callCtx, stop := context.WithTimeout(ctx, timeout)
		defer stop()
		return connections[route.ID].Request(callCtx, r)
	}
	write := func(data string) osd.Operation {
		return osd.Operation{Code: osd.WriteFull, Length: uint64(len(data)), Data: []byte(data)}
	}
	t.Run("plain write is never answered", func(t *testing.T) {
		_, err := send(5*time.Second, "full-plain", nil, write("plain"))
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &unknown) {
			t.Fatal("a write to a full pool must end as an unknown outcome, not a reply", err)
		}
		if state := poolObserve(t, ctx, 1, "full-plain", "", ""); state.Code != -2 {
			t.Fatal("the dropped write created an object", state.Code)
		}
	})
	t.Run("FULL_TRY gets the quota refusal", func(t *testing.T) {
		_, err := send(20*time.Second, "full-try", func(r *osd.Request) { r.FullTry = true }, write("try"))
		var server *osd.Error
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &server) || errors.As(err, &unknown) || server.Code != -122 {
			t.Fatal("expected a known -EDQUOT", err)
		}
		if state := poolObserve(t, ctx, 1, "full-try", "", ""); state.Code != -2 {
			t.Fatal("the refused write created an object", state.Code)
		}
	})
	t.Run("FULL_TRY refusal keeps earlier output", func(t *testing.T) {
		seeded := []byte("seed-full-b")
		// Only a write that grows the object is refused.
		grown := write(strings.Repeat("grown", 16))
		for _, first := range []osd.Operation{{Code: osd.Stat}, {Code: osd.Read, Length: 64}} {
			reply, err := send(20*time.Second, "full-b", func(r *osd.Request) { r.FullTry = true }, first, grown)
			var server *osd.Error
			var unknown *messenger.OutcomeUnknownError
			if !errors.As(err, &server) || errors.As(err, &unknown) || server.Code != -122 {
				t.Fatalf("opcode %#x before the refused write: %v", first.Code, err)
			}
			if data := reply.Operations[0].Data; first.Code == osd.Read && !bytes.Equal(data, seeded) || first.Code == osd.Stat && len(data) != 16 {
				t.Fatalf("opcode %#x lost its output: %x", first.Code, data)
			}
			// The same connection still serves the unchanged object.
			route := poolPlace(t, ctx, 1, "full-b", "")
			after, err := connections[route.ID].Request(ctx, pools.request(route, osd.Operation{Code: osd.Read, Length: 64}))
			if err != nil || !bytes.Equal(after.Operations[0].Data, seeded) {
				t.Fatal("object or session after the refusal", err)
			}
		}
	})
	t.Run("FULL_FORCE writes and deletes despite the flag", func(t *testing.T) {
		reply, err := send(20*time.Second, "full-force", func(r *osd.Request) { r.FullForce = true }, write("forced"))
		if err != nil || reply.Flags&cephosd.FlagOnDisk == 0 {
			t.Fatal("forced write", err)
		}
		if state := poolObserve(t, ctx, 1, "full-force", "", ""); state.Code != 0 || !bytes.Equal(state.Data, []byte("forced")) || reply.UserVersion != state.Version {
			t.Fatal("native object differs after the forced write", state.Code)
		}
		reply, err = send(20*time.Second, "full-a", func(r *osd.Request) { r.FullForce = true }, osd.Operation{Code: osd.Delete})
		if err != nil || reply.Flags&cephosd.FlagOnDisk == 0 {
			t.Fatal("forced delete", err)
		}
		if state := poolObserve(t, ctx, 1, "full-a", "", ""); state.Code != -2 {
			t.Fatal("forced delete left the object", state.Code)
		}
	})
	t.Run("misuse is refused before submission", func(t *testing.T) {
		route := poolPlace(t, ctx, 1, "full-b", "")
		o := mutationConnection(t, c, ctx, route)
		defer cleanuptest.Close(o)
		for _, edit := range []func(*osd.Request){
			func(r *osd.Request) { r.FullTry, r.FullForce = true, true },
		} {
			r := pools.request(route, write("x"))
			r.ModificationTime = osd.Time{Seconds: 1700000801}
			edit(&r)
			if reply, err := o.Request(ctx, r); err == nil || reply.Submission != (osd.Submission{}) {
				t.Fatal("conflicting full flags were submitted", err)
			}
		}
		read := pools.request(route, osd.Operation{Code: osd.Read, Length: 4})
		read.FullTry = true
		if reply, err := o.Request(ctx, read); err == nil || reply.Submission != (osd.Submission{}) {
			t.Fatal("a read vector carried a full flag", err)
		}
	})
}

type fullRatios struct {
	Nearfull, Backfillfull, Full float64
	Epoch                        uint32
	FullOSDs                     []int32
	OwnedFlags                   map[string]string
}

func nativeFullRatios(t *testing.T, ctx context.Context, set map[string]float64) fullRatios {
	t.Helper()
	input := map[string]any{}
	if set != nil {
		input["set"] = set
	}
	r := nativePool(t, ctx, "fullratios", input)
	return fullRatios{r.NearfullRatio, r.BackfillfullRatio, r.FullRatio, r.Epoch, r.FullOSDs, r.OwnedFlags}
}

func hasPoolFlag(names, flag string) bool {
	for _, name := range strings.Split(names, ",") {
		if name == flag {
			return true
		}
	}
	return false
}

// Lowering the cluster's full ratios below the OSDs' actual use makes the
// OSDs report full and the MON flag every pool full (not full_quota): a plain
// write is never answered, FULL_TRY gets -ENOSPC, FULL_FORCE and reads
// proceed, and after the ratios are restored and the flag clears a plain
// write is answered again. The ratios are restored even on failure. It needs
// BlueStore: fullness is measured on the BlueStore devices, not MemStore.
//
//scenario:covers CLIENT to OSD
//fixture:isolated lowers the OSDMap full ratios; the cleanup restores them but does not confirm the restored ratio values
func TestCephOSDFullRatioIntegration(t *testing.T) {
	if nativeProfile().OSDStore != "bluestore" {
		t.Skip("OSD fullness is measured on the BlueStore fixture")
	}
	fixture := osdFixture
	if isReplicatedPGFixtureProfile() {
		fixture = replicatedPGFixture
	}
	c, _, base, _ := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 420*time.Second)
	defer cancel()
	pools := createOwnedPools(t, ctx, base, 1)
	poolSeed(t, ctx, 1, "ratio-seed", "", []byte("seeded before full"), nil)
	original := nativeFullRatios(t, ctx, nil)
	if original.Full <= 0 || len(original.FullOSDs) != 0 {
		t.Fatalf("cluster is not in a known non-full state: %+v", original)
	}
	restore := map[string]float64{"nearfull": original.Nearfull, "backfillfull": original.Backfillfull, "full": original.Full}
	waitFlag := func(ctx context.Context, want bool) fullRatios {
		deadline := time.Now().Add(180 * time.Second)
		for {
			r := nativeFullRatios(t, ctx, nil)
			if hasPoolFlag(r.OwnedFlags["1"], "full") == want && (len(r.FullOSDs) > 0) == want {
				return r
			}
			if !pollAgain(deadline, 3*time.Second) {
				t.Fatalf("pool full flag never became %v: %+v", want, r)
			}
		}
	}
	restored := false
	t.Cleanup(func() {
		if restored {
			return
		}
		cleanup, stop := context.WithTimeout(context.Background(), 200*time.Second)
		defer stop()
		nativeFullRatios(t, cleanup, restore)
		waitFlag(cleanup, false)
	})
	nativeFullRatios(t, ctx, map[string]float64{"nearfull": 0.0005, "backfillfull": 0.0008, "full": 0.001})
	full := waitFlag(ctx, true)
	t.Logf("full at epoch %d: OSDs %v, owned pool flags %q", full.Epoch, full.FullOSDs, full.OwnedFlags["1"])
	if hasPoolFlag(full.OwnedFlags["1"], "full_quota") {
		t.Fatal("OSD fullness was reported as a quota")
	}
	connections := map[int32]*osd.Connection{}
	defer func() {
		for _, connection := range connections {
			_ = connection.Close()
		}
	}()
	send := func(timeout time.Duration, object string, configure func(*osd.Request), ops ...osd.Operation) (osd.Reply, error) {
		route := poolPlace(t, ctx, 1, object, "")
		if connections[route.ID] == nil {
			connections[route.ID] = mutationConnection(t, c, ctx, route)
		}
		r := pools.request(route, ops...)
		if ops[0].Code != osd.Read {
			r.ModificationTime = osd.Time{Seconds: 1700000900}
		}
		if configure != nil {
			configure(&r)
		}
		callCtx, stop := context.WithTimeout(ctx, timeout)
		defer stop()
		return connections[route.ID].Request(callCtx, r)
	}
	write := func(data string) osd.Operation {
		return osd.Operation{Code: osd.WriteFull, Length: uint64(len(data)), Data: []byte(data)}
	}

	_, err := send(5*time.Second, "ratio-plain", nil, write("plain"))
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &unknown) {
		t.Fatal("a write to a full cluster must end as an unknown outcome, not a reply", err)
	}
	if state := poolObserve(t, ctx, 1, "ratio-plain", "", ""); state.Code != -2 {
		t.Fatal("the dropped write created an object", state.Code)
	}
	_, err = send(20*time.Second, "ratio-try", func(r *osd.Request) { r.FullTry = true }, write("try"))
	var server *osd.Error
	if !errors.As(err, &server) || errors.As(err, &unknown) || server.Code != -28 {
		t.Fatal("expected a known -ENOSPC", err)
	}
	if state := poolObserve(t, ctx, 1, "ratio-try", "", ""); state.Code != -2 {
		t.Fatal("the refused write created an object", state.Code)
	}
	kept, err := send(20*time.Second, "ratio-seed", func(r *osd.Request) {
		r.FullTry, r.ModificationTime = true, osd.Time{Seconds: 1700000901}
	}, osd.Operation{Code: osd.Read, Length: 64}, write(strings.Repeat("grown", 16)))
	if !errors.As(err, &server) || errors.As(err, &unknown) || server.Code != -28 || !bytes.Equal(kept.Operations[0].Data, []byte("seeded before full")) {
		t.Fatal("a refused vector lost its known code or its read output", err)
	}
	reply, err := send(20*time.Second, "ratio-force", func(r *osd.Request) { r.FullForce = true }, write("forced"))
	if err != nil || reply.Flags&cephosd.FlagOnDisk == 0 {
		t.Fatal("forced write", err)
	}
	if state := poolObserve(t, ctx, 1, "ratio-force", "", ""); state.Code != 0 || !bytes.Equal(state.Data, []byte("forced")) || state.Version != reply.UserVersion {
		t.Fatal("native object differs after the forced write", state.Code)
	}
	read, err := send(20*time.Second, "ratio-seed", nil, osd.Operation{Code: osd.Read, Length: 64})
	if err != nil || !bytes.Equal(read.Operations[0].Data, []byte("seeded before full")) {
		t.Fatal("read from a full cluster", err)
	}

	nativeFullRatios(t, ctx, restore)
	cleared := waitFlag(ctx, false)
	restored = true
	if cleared.Full != original.Full || cleared.Nearfull != original.Nearfull || cleared.Backfillfull != original.Backfillfull {
		t.Fatalf("ratios were not restored: %+v vs %+v", cleared, original)
	}
	reply, err = send(20*time.Second, "ratio-after", nil, write("after"))
	if err != nil || reply.Flags&cephosd.FlagOnDisk == 0 {
		t.Fatal("plain write after the full flag cleared", err)
	}
	if state := poolObserve(t, ctx, 1, "ratio-after", "", ""); state.Code != 0 || !bytes.Equal(state.Data, []byte("after")) {
		t.Fatal("native object differs after the flag cleared", state.Code)
	}
	t.Logf("full flag cleared at epoch %d", cleared.Epoch)
}
