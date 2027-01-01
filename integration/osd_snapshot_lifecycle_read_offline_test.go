package integration_test

import (
	"encoding/json"
	"reflect"
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
)

func TestSnapLifecycleClones(t *testing.T) {
	var listing snapCLIListing
	raw := `{"name":"x","seq":5,"clones":[{"id":5,"snapshots":[{"id":5},{"id":4}],"size":3,"overlaps":[]},{"id":"head","snapshots":[],"size":4}]}`
	if err := json.Unmarshal([]byte(raw), &listing); err != nil {
		t.Fatal(err)
	}
	got := snapLifecycleClones(t, listing)
	want := map[uint64][]uint64{5: {4, 5}, cephosd.NoSnap: {}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("clones %v, want %v", got, want)
	}
}
