package integration_test

import (
	"context"
	"errors"
	"fmt"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"sort"
	"testing"
	"time"
)

// PGNLS_FILTER with the OSD's built-in "plain" filter lists only objects whose
// attribute equals the value; rejected objects still advance the cursor. The
// expected set comes from native xattr observation of every seeded object.
//
// The filtered listing must return exactly the objects whose value equals the
// filter value (not prefix matches); the object-class filter hello.hello
// (cls_hello's registered PGLS filter, same input as plain) returns the same
// set. A class outside osd_class_load_list is a known -1 (EPERM); an unknown
// filter of a loaded class and plain input whose length runs past the end are
// a known -22 (EINVAL). A short declared plain input length is not tested: the
// filter input and the cursor share one stream, so the OSD reads cursor bytes
// as the value and answers successfully, which the client cannot detect.
//
// Not verified: other object-class filters, the legacy unordered PGLS_FILTER,
// and filtered listing across PG splits.
//
//scenario:covers CLIENT to OSD
//fixture:shareable filtered PG listing of seeded objects in one owned pool; checked owned-pool cleanup removes it
func TestCephOSDPGListFilterIntegration(t *testing.T) {
	fixture := osdFixture
	modern := isReplicatedPGFixtureProfile()
	if modern {
		fixture = replicatedPGFixture
	}
	c, _, base, _ := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	createOwnedPools(t, ctx, base, 1)
	tags := map[string]string{}
	var names []string
	for i := 0; i < 9; i++ {
		name := fmt.Sprintf("filter-object-%d", i)
		var attrs []nativeXattrEntry
		switch i % 3 {
		case 0:
			attrs = []nativeXattrEntry{{Name: []byte("tag"), Value: []byte("keep")}}
		case 1:
			attrs = []nativeXattrEntry{{Name: []byte("tag"), Value: []byte("keeper")}}
		}
		poolSeed(t, ctx, 1, name, "", []byte(name), attrs)
		names = append(names, name)
	}
	// Expected from native observation, not from the seeds.
	want := map[string]bool{}
	byPG := map[string]osdFixtureOracle{}
	for _, name := range names {
		state := poolObserve(t, ctx, 1, name, "", "")
		tags[name] = xattrInventory(state)["tag"]
		if tags[name] == "keep" {
			want[name] = true
		}
		route := poolPlace(t, ctx, 1, name, "")
		if _, ok := byPG[route.PGID]; !ok {
			byPG[route.PGID] = route
		}
	}
	if len(want) != 3 {
		t.Fatal("native seeds differ", tags)
	}
	list := func(route osdFixtureOracle, filter *cephosd.PGListFilter) ([]string, error) {
		o := mutationConnection(t, c, ctx, route)
		defer cleanuptest.Close(o)
		target := osd.PGListTarget{Pool: uint64(route.Pool), Seed: route.Hash, Primary: route.ID}
		if modern {
			target.Seed = route.PG
		}
		var got []string
		var cursor []byte
		for page := 0; page < 50; page++ {
			reply, err := o.ListPG(ctx, osd.PGListRequest{MapEpoch: route.Epoch, PG: target, Cursor: cursor, Count: 2, MaxOutputBytes: 4096, Filter: filter})
			if err != nil {
				return got, err
			}
			for _, e := range reply.Entries {
				got = append(got, e.Object)
			}
			if reply.End {
				return got, nil
			}
			cursor = reply.Cursor.Raw
		}
		t.Fatal("listing did not end")
		return nil, nil
	}
	plain := osd.PlainPGListFilter("_tag", []byte("keep"))
	// cls_hello registers a class filter "hello" with the plain filter's
	// input and semantics; it exercises the object-class filter path.
	hello := cephosd.PGListFilter{Name: "hello.hello", Input: plain.Input}
	var filtered, viaClass, all []string
	for _, route := range byPG {
		got, err := list(route, &plain)
		if err != nil {
			t.Fatal("filtered listing", err)
		}
		filtered = append(filtered, got...)
		got, err = list(route, &hello)
		if err != nil {
			t.Fatal("class-filtered listing", err)
		}
		viaClass = append(viaClass, got...)
		got, err = list(route, nil)
		if err != nil {
			t.Fatal("unfiltered listing", err)
		}
		all = append(all, got...)
	}
	sort.Strings(filtered)
	sort.Strings(viaClass)
	var expected []string
	for name := range want {
		expected = append(expected, name)
	}
	sort.Strings(expected)
	if fmt.Sprint(filtered) != fmt.Sprint(expected) || fmt.Sprint(viaClass) != fmt.Sprint(expected) || len(all) != len(names) {
		t.Fatalf("filtered %v, class filter %v, want %v; unfiltered %d of %d", filtered, viaClass, expected, len(all), len(names))
	}
	var route osdFixtureOracle
	for _, r := range byPG {
		route = r
		break
	}
	// A class outside osd_class_load_list is refused at load (-EPERM is
	// propagated); a missing filter in a loadable class and undecodable plain
	// input are -EINVAL.
	for name, tc := range map[string]struct {
		filter cephosd.PGListFilter
		code   int32
	}{
		"class outside the load list":   {cephosd.PGListFilter{Name: "nosuchclass.filter"}, -1},
		"missing filter in hello class": {cephosd.PGListFilter{Name: "hello.nosuchfilter"}, -22},
		// The OSD reads the filter input and then the cursor from one stream,
		// so only input running past the end is unambiguously malformed.
		"plain input past the end": {cephosd.PGListFilter{Name: "plain", Input: []byte{0xf0, 0xff, 0xff, 0xff}}, -22},
	} {
		_, err := list(route, &tc.filter)
		var server *osd.Error
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &server) || errors.As(err, &unknown) || server.Code != tc.code {
			t.Fatal(name, "expected a known refusal", tc.code, err)
		}
	}
	t.Logf("plain filter kept %v of %d objects across %d PGs", filtered, len(names), len(byPG))
}
