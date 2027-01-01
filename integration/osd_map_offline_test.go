package integration_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
)

func TestOSDMapEvidenceKeepsDistinctMapsAndRejectsChangedDuplicates(t *testing.T) {
	directory := t.TempDir()
	received := make(map[string][sha256.Size]byte)
	for _, kind := range []string{"full", "incremental"} {
		for epoch := uint32(1); epoch <= 40; epoch++ {
			blob := cephmaps.OSDBlob{Epoch: epoch, Data: []byte{byte(epoch), 0, 255}}
			for attempt := 0; attempt < 2; attempt++ {
				first, err := preserveOSDMapEvidence(directory, kind, blob, received)
				if err != nil || first != (attempt == 0) {
					t.Fatal("repeated map evidence", kind, epoch, first, err)
				}
			}
			blob.Data = []byte("different bytes")
			if _, err := preserveOSDMapEvidence(directory, kind, blob, received); err == nil {
				t.Fatal("same-epoch different bytes were silently deduplicated")
			}
			retained, err := os.ReadFile(filepath.Join(directory, fmt.Sprintf("osd-map-%s-%d.bin", kind, epoch)))
			if err != nil || !bytes.Equal(retained, []byte{byte(epoch), 0, 255}) {
				t.Fatal("original map evidence was overwritten", kind, epoch, err)
			}
		}
	}
	if len(received) != 80 {
		t.Fatal("different kinds and epochs were collapsed", len(received))
	}
}
