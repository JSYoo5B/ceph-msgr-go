package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephOSDOmapServerCapsIntegration compares Go OMAPGETKEYS and
// OMAPGETVALS pages with native C rados_read_op_omap_get_keys2/get_vals2
// pages while every owned OSD enforces osd_max_omap_entries_per_request=3 and
// osd_max_omap_bytes_per_request=32, set through the MON's central
// configuration and restored to the exact prior entries
// (integration/fixture/osd_limits.go). The pinned handlers clamp the
// requested count to the entry cap and stop before adding an entry once the
// page holds the byte cap, so the first entry of a page is returned even when
// it alone exceeds the cap; a stop inside the prefix sets the more byte, and
// a page that ends at the prefix or the last key does not
// (ceph/ceph/blob/v20.2.4/src/osd/PrimaryLogPG.cc OMAPGETKEYS, OMAPGETVALS).
// OMAPGETVALSBYKEYS has no cap. Each page's raw entries, more byte, aggregate
// and per-op result must equal the native page and the source-derived keys; a
// caller-driven walk from the empty cursor reaches every key exactly once.
// After the restore the same first pages return the whole inventory with
// more=false, so the truncation came from the caps. The product sends the
// caller's count unchanged and neither paginates nor interprets the pages.
//
// The native inventory around each read pages past the caps after the last
// key (tools/osd_omap_native.py inventory_pages), so no key holds NUL. Not
// verified: the caps on EC pools and on snapshot reads.
//
//scenario:covers CLIENT to OSD
//fixture:shareable sets OSD OMAP caps in central config, restored with readback; reads only its owned UUID object
func TestCephOSDOmapServerCapsIntegration(t *testing.T) {
	c, _, base, _ := osdFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	baseline := []byte{0, 0xff, 'c', 'a', 'p', 's'}
	big := bytes.Repeat([]byte{0, 0xff, 'B', 10}, 25)
	longK, longL := "c"+strings.Repeat("k", 40), "c"+strings.Repeat("l", 40)
	entries := []omapNativeEntry{{[]byte("a0"), []byte("v0")}, {[]byte("a1"), []byte("v1")}, {[]byte("a2"), []byte("v2")}, {[]byte("a3"), []byte("v3")},
		{[]byte("b-big"), big}, {[]byte("b-small"), []byte("s")}, {[]byte(longK), []byte("x")}, {[]byte(longL), []byte("y")}, {[]byte("\xff"), []byte{0, 0xff}}}
	sort.Slice(entries, func(i, j int) bool { return bytes.Compare(entries[i].Key, entries[j].Key) < 0 })
	keys := make([][]byte, len(entries))
	names := make([]string, len(entries))
	for i, entry := range entries {
		keys[i], names[i] = entry.Key, string(entry.Key)
	}
	prepared := false
	capped := false
	restoreCaps := func(ctx context.Context) error {
		if !capped {
			return nil
		}
		if err := testcluster.ControlDaemon(ctx, dir, "limit", "osd-omap", "restore"); err != nil {
			return err
		}
		capped = false
		return nil
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 60*time.Second)
		defer stop()
		if err := restoreCaps(cleanup); err != nil {
			t.Error("restore owned OMAP caps", err)
		}
		if prepared {
			nativeOmapRead(t, cleanup, base, "cleanup", omapNativeInput{})
			prepared = false
		}
	})
	seed := nativeOmapRead(t, ctx, base, "prepare", omapNativeInput{Baseline: baseline, Entries: entries})
	prepared = true
	if seed.Before.Code != 0 || !bytes.Equal(seed.Before.Data, baseline) || seed.Before.Omap == nil || len(seed.Before.Omap.Operations) != 2 || !reflect.DeepEqual(seed.Before.Omap.Operations[1].Entries, entries) {
		t.Fatal("exclusive native baseline byte/OMAP inventory differs")
	}
	routing := nativeMutation(t, ctx, map[string]any{"compare": false, "placement": true, "object": seed.Object, "namespace": ""})
	oracle := routing.Placement
	if routing.Actual.Code != 0 || !bytes.Equal(routing.Actual.Data, baseline) || oracle.Name != seed.Object || oracle.Namespace != "" || oracle.Pool != base.Pool || oracle.Epoch < base.Epoch || oracle.ID < 0 || oracle.Address == "" {
		t.Fatal("caller native UUID placement differs")
	}
	o := mutationConnection(t, c, ctx, oracle)
	defer o.Close()
	page := func(code cephmsgr.OSDOpcode, start, prefix string, count uint64) cephmsgr.OSDOperation {
		return cephmsgr.OSDOperation{Code: code, Omap: cephmsgr.OSDOmapInput{StartAfter: start, Prefix: prefix, MaxEntries: count, MaxOutputBytes: 64 << 10}}
	}
	keysPage := func(start string) cephmsgr.OSDOperation { return page(cephmsgr.OSDGetOmapKeys, start, "", 10) }
	valsPage := func(start, prefix string) cephmsgr.OSDOperation {
		return page(cephmsgr.OSDGetOmapValues, start, prefix, 10)
	}
	bykeys := cephmsgr.OSDOperation{Code: cephmsgr.OSDGetOmapValuesByKeys, Omap: cephmsgr.OSDOmapInput{Keys: names, MaxOutputBytes: 64 << 10}}
	actions := func(ops []cephmsgr.OSDOperation) []omapNativeAction {
		result := make([]omapNativeAction, 0, len(ops))
		for _, op := range ops {
			action := omapNativeAction{StartAfter: []byte(op.Omap.StartAfter), Prefix: []byte(op.Omap.Prefix), MaxReturn: op.Omap.MaxEntries}
			switch op.Code {
			case cephmsgr.OSDGetOmapKeys:
				action.Op = "keys"
			case cephmsgr.OSDGetOmapValues:
				action.Op = "vals"
			default:
				action.Op = "bykeys"
				for _, key := range op.Omap.Keys {
					action.Keys = append(action.Keys, []byte(key))
				}
			}
			result = append(result, action)
		}
		return result
	}
	type pageResult struct {
		Keys []string `json:"keys"`
		More *bool    `json:"more"`
	}
	type caseEvidence struct {
		Name   string            `json:"name"`
		Capped bool              `json:"capped"`
		Native omapNativeReceipt `json:"native"`
		Go     cephmsgr.OSDReply `json:"go_reply"`
	}
	evidence := struct {
		Schema    int               `json:"schema_version"`
		Source    string            `json:"source_commit"`
		Placement osdFixtureOracle  `json:"caller_placement"`
		Caps      map[string]string `json:"effective_caps"`
		Cases     []caseEvidence    `json:"cases"`
	}{Schema: 1, Source: seed.Commit, Placement: oracle}
	defer func() {
		data, err := json.Marshal(evidence)
		if err != nil || len(data) > 512<<10 {
			t.Error("bounded OMAP caps evidence", err)
			return
		}
		if err := os.WriteFile(filepath.Join(dir, "osd-omap-caps-results.json"), data, 0644); err != nil {
			t.Error(err)
		}
	}()
	// read sends one vector, compares every page with the native page of the
	// same vector, and returns the decoded Go pages.
	read := func(t *testing.T, name string, ops []cephmsgr.OSDOperation) []pageResult {
		t.Helper()
		input := omapNativeInput{Object: oracle.Name, InventoryKeys: keys, InventoryPages: 16, Operations: actions(ops)}
		native := nativeOmapRead(t, ctx, base, "observe", input)
		request := osdObjectRequest(oracle, ops...)
		reply, err := o.Request(ctx, request)
		if err != nil || native.Vector.Aggregate != 0 || reply.Code != 0 {
			t.Fatal("Go/native capped OMAP read", native.Vector.Aggregate, err)
		}
		if reply.Transaction == 0 || reply.Submission.Transaction != reply.Transaction || reply.Object != oracle.Name || reply.PG.Seed != oracle.Hash || reply.RetryAttempt != 0 || len(reply.Operations) != len(ops) || len(native.Vector.Operations) != len(ops) {
			t.Fatal("OMAP raw reply identity/result count differs")
		}
		var pages []pageResult
		var raw []byte
		for i, result := range reply.Operations {
			op, expected := ops[i], native.Vector.Operations[i]
			raw = append(raw, result.Data...)
			if result.Code != op.Code || result.PayloadLength != uint32(len(result.Data)) || expected.Opcode != uint16(op.Code) {
				t.Fatal("ordered OMAP output boundaries differ", i)
			}
			got, more := decodeOmapRead(t, op.Code, result.Data)
			if result.Result != expected.Result || !reflect.DeepEqual(got, expected.Entries) || !reflect.DeepEqual(more, expected.More) {
				t.Fatalf("raw Go OMAP page differs from independent native page: op=%d result=%d/%d entries=%q/%q more=%s/%s", i, result.Result, expected.Result, got, expected.Entries, omapMoreText(more), omapMoreText(expected.More))
			}
			var p pageResult
			for _, entry := range got {
				p.Keys = append(p.Keys, string(entry.Key))
				if op.Code == cephmsgr.OSDGetOmapValues || op.Code == cephmsgr.OSDGetOmapValuesByKeys {
					if want := entries[sort.Search(len(entries), func(j int) bool { return bytes.Compare(entries[j].Key, entry.Key) >= 0 })]; !bytes.Equal(want.Key, entry.Key) || !bytes.Equal(want.Value, entry.Value) {
						t.Fatal("OMAP page value differs from the native seed", entry.Key)
					}
				}
			}
			p.More = more
			pages = append(pages, p)
		}
		if !bytes.Equal(raw, reply.RawData) {
			t.Fatal("raw data concatenation differs")
		}
		after := nativeOmapRead(t, ctx, base, "observe", input)
		if !reflect.DeepEqual(native.Before, after.After) || !reflect.DeepEqual(native.Before.nativeXattrSnapshot, seed.Before.nativeXattrSnapshot) {
			t.Fatal("Go read changed native bytes/xattrs/OMAP/version/mtime")
		}
		inventory := append([]omapNativeEntry(nil), after.After.Omap.Operations[0].Entries...)
		for _, more := range after.After.Continuation {
			inventory = append(inventory, more.Operations[0].Entries...)
		}
		if !reflect.DeepEqual(inventory, entries) || !reflect.DeepEqual(after.After.Omap.Operations[1].Entries, entries) {
			t.Fatal("native paged inventory differs from the seed")
		}
		evidence.Cases = append(evidence.Cases, caseEvidence{Name: name, Capped: capped, Native: native, Go: reply})
		return pages
	}
	expect := func(t *testing.T, got pageResult, more bool, keys ...string) {
		t.Helper()
		if got.More == nil || *got.More != more || !reflect.DeepEqual(got.Keys, keys) {
			t.Fatalf("page keys=%q more=%s, source-derived keys=%q more=%v", got.Keys, omapMoreText(got.More), keys, more)
		}
	}
	readReceipt := func() xattrLimitNativeReceipt {
		t.Helper()
		var result xattrLimitNativeReceipt
		f, err := os.Open(filepath.Join(dir, "osd-omap-limits.json"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		data, err := io.ReadAll(io.LimitReader(f, 16385))
		if err != nil || len(data) > 16384 {
			t.Fatal("OMAP cap receipt exceeds bound", err)
		}
		if err := json.Unmarshal(data, &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	const entryCap, byteCap = "osd_max_omap_entries_per_request", "osd_max_omap_bytes_per_request"
	// Recorded first: an apply whose wait failed may still have run, and the
	// cleanup restores it through the same control.
	capped = true
	if err := testcluster.ControlDaemon(ctx, dir, "limit", "osd-omap", "apply"); err != nil {
		t.Fatal("apply effective OMAP caps", err)
	}
	receipt := readReceipt()
	if receipt.Schema != 1 || receipt.Section != "osd" || len(receipt.Prior) != 2 || len(receipt.Before) != oracle.Replicas || len(receipt.Owned) != oracle.Replicas || len(receipt.Applied) != len(receipt.Before) || receipt.Before["osd."+strconv.Itoa(int(oracle.ID))] == nil {
		t.Fatal("effective owned OSD cap receipt identity differs")
	}
	for daemon, options := range receipt.Applied {
		if len(options) != 2 || options[entryCap] != "3" || options[byteCap] != "32" || receipt.Owned[daemon] == "" {
			t.Fatal("every owned OSD must enforce both OMAP caps", daemon, options)
		}
		if before := receipt.Before[daemon]; before[entryCap] == "3" || before[byteCap] == "32" {
			t.Fatal("OMAP caps were already in effect before the test", daemon, before)
		}
	}
	evidence.Caps = receipt.Applied["osd."+strconv.Itoa(int(oracle.ID))]
	t.Run("entry cap stops keys and values", func(t *testing.T) {
		pages := read(t, "entry cap", []cephmsgr.OSDOperation{keysPage(""), valsPage("", "")})
		expect(t, pages[0], true, "a0", "a1", "a2")
		expect(t, pages[1], true, "a0", "a1", "a2")
	})
	t.Run("one entry over the byte cap is returned alone", func(t *testing.T) {
		pages := read(t, "byte cap", []cephmsgr.OSDOperation{valsPage("a3", ""), keysPage("b-small")})
		expect(t, pages[0], true, "b-big")
		expect(t, pages[1], true, longK)
	})
	t.Run("prefix stop is more and prefix end is not", func(t *testing.T) {
		pages := read(t, "prefix", []cephmsgr.OSDOperation{valsPage("", "b"), valsPage("b-big", "b"), keysPage(longL)})
		expect(t, pages[0], true, "b-big")
		expect(t, pages[1], false, "b-small")
		expect(t, pages[2], false, "\xff")
	})
	t.Run("by-keys read is not capped", func(t *testing.T) {
		pages := read(t, "bykeys", []cephmsgr.OSDOperation{bykeys})
		if pages[0].More != nil || !reflect.DeepEqual(pages[0].Keys, names) {
			t.Fatalf("uncapped by-keys read returned %q", pages[0].Keys)
		}
	})
	for _, code := range []cephmsgr.OSDOpcode{cephmsgr.OSDGetOmapKeys, cephmsgr.OSDGetOmapValues} {
		t.Run(fmt.Sprintf("caller walk opcode %x", code), func(t *testing.T) {
			var walked []string
			start := ""
			for i := 0; ; i++ {
				if i == len(entries)+1 {
					t.Fatal("walk did not end")
				}
				got := read(t, fmt.Sprintf("walk %x page %d", code, i), []cephmsgr.OSDOperation{page(code, start, "", 10)})[0]
				if len(got.Keys) == 0 || len(got.Keys) > 3 {
					t.Fatal("capped page size", got.Keys)
				}
				walked = append(walked, got.Keys...)
				if !*got.More {
					break
				}
				start = got.Keys[len(got.Keys)-1]
			}
			if !reflect.DeepEqual(walked, names) {
				t.Fatalf("walk keys=%q, want every key once %q", walked, names)
			}
		})
	}
	if t.Failed() {
		return
	}
	if err := restoreCaps(ctx); err != nil {
		t.Fatal("restore effective OMAP caps", err)
	}
	restored := readReceipt()
	if !reflect.DeepEqual(receipt.Prior, restored.Prior) || !reflect.DeepEqual(receipt.Before, restored.Restored) {
		t.Fatal("OMAP caps were not restored to the exact prior effective values")
	}
	t.Run("restored caps return the whole inventory", func(t *testing.T) {
		pages := read(t, "restored", []cephmsgr.OSDOperation{keysPage(""), valsPage("", "")})
		expect(t, pages[0], false, names...)
		expect(t, pages[1], false, names...)
	})
	if _, err := o.Request(ctx, osdObjectRequest(oracle, cephmsgr.OSDOperation{Code: cephmsgr.OSDStat})); err != nil {
		t.Fatal("connection after capped reads", err)
	}
}

// omapMoreText prints a decoded more byte, which BYKEYS pages lack.
func omapMoreText(more *bool) string {
	if more == nil {
		return "absent"
	}
	return strconv.FormatBool(*more)
}
