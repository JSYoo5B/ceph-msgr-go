package maps

import (
	"encoding/hex"
	"errors"
	"net/netip"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func mgrServicesLiteralFront(t *testing.T, services string) []byte {
	t.Helper()
	// The raw services map is followed by two independent ModuleInfo literals.
	// Their names and v2/v1 envelopes make service-to-module alignment visible.
	const available = "02000000" +
		"020112000000050000006166746572010000000000000000" + // after, true, empty error/options
		"010111000000040000006c617374000400000073746f70" // last, false, stop
	tail, err := hex.DecodeString(services + available)
	if err != nil {
		t.Fatal(err)
	}
	body := wire.Encoder{}
	body.U32(8)
	codec.EncodeAddresses(&body, []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("[2001:db8::1]:6800")}})
	body.U64(99)
	body.U8(1)
	body.String("active")
	body.U32(0) // standbys
	body.U32(0) // explicit enabled modules
	body.Raw(tail)
	body.Raw([]byte{1, 2, 3, 4, 5, 6, 7, 8}) // v7 active_change timestamp
	body.Raw(make([]byte, 36))               // empty v8–v14 MgrMap tail
	front := wire.Encoder{}
	front.Struct(14, 6, body.Data)
	return front.Data
}

func TestMgrServicesNativeLayout(t *testing.T) {
	// Literal little-endian map entries follow fixed Tentacle MgrMap.h, without
	// a Go service-map encoder. URI spelling is deliberately left opaque.
	const services = "03000000" +
		"0900000064617368626f617264" + // dashboard
		"2b00000048545450533a2f2f4578616d706c652e696e76616c69643a393434332f61253246623f583d312346726167" +
		"05000000656d70747900000000" + // empty: empty string
		"0a00000070726f6d657468657573" + // prometheus
		"1a000000687474703a2f2f5b323030313a6462383a3a315d3a393238332f"
	want := map[string]string{
		"dashboard":  "HTTPS://Example.invalid:9443/a%2Fb?X=1#Frag",
		"empty":      "",
		"prometheus": "http://[2001:db8::1]:9283/",
	}
	front := mgrServicesLiteralFront(t, services)
	mgr, err := DecodeMgr(front, 0)
	if err != nil || mgr.Epoch != 8 || mgr.GlobalID != 99 || !mgr.Available || mgr.Name != "active" || len(mgr.Addresses) != 1 || !reflect.DeepEqual(mgr.Services, want) || !reflect.DeepEqual(mgr.AvailableModules, []cephmaps.ModuleInfo{{Name: "after", CanRun: true}, {Name: "last", ErrorString: "stop"}}) {
		t.Fatal("raw services or following module metadata changed", mgr, err)
	}
	other, err := DecodeMgr(front, 0)
	if err != nil {
		t.Fatal(err)
	}
	clear(front)
	if !reflect.DeepEqual(mgr.Services, want) {
		t.Fatal("service strings retained receive-buffer storage", mgr.Services)
	}
	mgr.Services["dashboard"] = "caller changed"
	delete(mgr.Services, "empty")
	if !reflect.DeepEqual(other.Services, want) {
		t.Fatal("decoded service maps shared caller-owned storage", other.Services)
	}
	empty, err := DecodeMgr(mgrServicesLiteralFront(t, "00000000"), 0)
	if err != nil || empty.Services == nil || len(empty.Services) != 0 || !reflect.DeepEqual(empty.AvailableModules, other.AvailableModules) {
		t.Fatal("empty full service map retained entries or lost following modules", empty, err)
	}
}

func TestMgrMapRequiresAscendingServiceKeys(t *testing.T) {
	const first = "02000000" + "01000000620100000031" // two entries, starting with b=1
	for name, second := range map[string]string{
		"duplicate":  "01000000620100000032", // b=2
		"descending": "01000000610100000032", // a=2
	} {
		if _, err := DecodeMgr(mgrServicesLiteralFront(t, first+second), 0); !errors.Is(err, message.ErrFrame) {
			t.Errorf("%s service keys: %v", name, err)
		}
	}
}
