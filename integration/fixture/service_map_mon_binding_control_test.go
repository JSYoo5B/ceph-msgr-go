package main

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// The control's receipt keeps both handles' reads around the stop; the
// reference read is never attributed.
func TestServiceMapMonBindingReceiptFromTheOracle(t *testing.T) {
	answer := `{"code":0,"started":"2026-12-05T01:02:04Z","ended":"2026-12-05T01:02:05Z","status":` + serviceMapBindingStatus + `}`
	output := `{"binding":{"monmap_epoch":3,"rank":2,"started":"2026-12-05T01:02:03Z","ended":"2026-12-05T01:02:04Z"},` +
		`"before":{"bound":` + answer + `,"reference":` + answer + `},"ready":"2026-12-05T01:02:05Z","resumed":"2026-12-05T01:02:20Z",` +
		`"after":{"bound":{"code":-110,"error":"timed out","started":"2026-12-05T01:02:20Z","ended":"2026-12-05T01:02:35Z"},"reference":` + answer + `}}`
	var r serviceMapMonBindingReceiptV1
	decodeServiceMapMonInterrupt(&r, []byte(output), nil)
	if r.Error != "" || r.Binding.MonmapEpoch != 3 || *r.Binding.Rank != 2 || r.Ready == nil || r.Resumed == nil || r.Before == nil || r.After == nil {
		t.Fatalf("receipt %+v", r)
	}
	if r.Before.Bound.Source != "attributed" || r.Before.Reference.Source != "answered" || r.After.Bound.Source != "unavailable" ||
		r.After.Reference.Source != "answered" || r.After.Bound.Reason != "code -110: timed out" {
		t.Fatalf("reads before %+v after %+v", *r.Before, *r.After)
	}
	var failed serviceMapMonBindingReceiptV1
	decodeServiceMapMonInterrupt(&failed, []byte(`{"binding":{"error":"x"},"error":"binding unread"}`), nil)
	if failed.Error != "oracle: binding unread" || failed.Before != nil || failed.Binding.Error != "x" {
		t.Fatalf("failed receipt %+v", failed)
	}
	decodeServiceMapMonInterrupt(&failed, nil, errors.New("exit=1"))
	if failed.Error != "oracle: exit=1" {
		t.Fatalf("failed receipt %+v", failed)
	}
}

// Both public receipts of the per-MON reads are copied with the fixture's
// diagnostics.
func TestSaveMetadataCopiesTheServiceMapReceipts(t *testing.T) {
	out, diagnostics := t.TempDir(), t.TempDir()
	names := []string{"service-map-lifecycle-state.json", "service-map-mon-binding.json"}
	for _, name := range append(names, "service-map-mon-binding.json.tmp", "service-map-mon-binding."+strings.Repeat("ab", 16)+".ready") {
		if err := os.WriteFile(filepath.Join(out, name), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := saveMetadata(out, diagnostics); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(diagnostics)
	if err != nil {
		t.Fatal(err)
	}
	var copied []string
	for _, entry := range entries {
		copied = append(copied, entry.Name())
	}
	if !reflect.DeepEqual(copied, names) {
		t.Fatalf("copied %v, want %v", copied, names)
	}
}
