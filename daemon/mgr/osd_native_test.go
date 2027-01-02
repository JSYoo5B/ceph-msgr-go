package mgr

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestMGROSDNativeCommands compares actual session writes with Tentacle
// v20.2.4 Message::encode and the stable identity fields of ClientIdentFrame.
// The offline frame has fixed transport sequence numbers and a fixed cookie.
// The scripted OSD authenticates the authorizer separately.
//
//spec:vector MGR to OSD
func TestMGROSDNativeCommands(t *testing.T) {
	raw, err := os.ReadFile("../../internal/proto/command/testdata/mgr-osd-native-provenance.json")
	if err != nil {
		t.Fatal(err)
	}
	var proof struct {
		Fixtures struct {
			Ident    string
			Messages map[string][]string
		}
	}
	if err := json.Unmarshal(raw, &proof); err != nil {
		t.Fatal(err)
	}
	data, err := hex.DecodeString(proof.Fixtures.Ident)
	if err != nil {
		t.Fatal(err)
	}
	r := bytes.NewReader(data)
	reader := transport.NewReader(r, 4096)
	hello, err := reader.Read()
	if err != nil || hello.Tag != transport.Hello || len(hello.Segments) != 1 {
		t.Fatal("native HELLO", err)
	}
	h := wire.NewDecoder(hello.Segments[0])
	entity, peer := h.U8(), codec.DecodeAddress(h)
	if h.Done() != nil || entity != uint8(ceph.EntityTypeMgr) {
		t.Fatal("native HELLO identity", entity)
	}
	frame, err := reader.Read()
	if err != nil || frame.Tag != transport.ClientIdent || len(frame.Segments) != 1 || r.Len() != 0 {
		t.Fatal("native CLIENT_IDENT", err)
	}
	d := wire.NewDecoder(frame.Segments[0])
	addresses, target := codec.DecodeAddresses(d), codec.DecodeAddress(d)
	name, seq, supported, required, flags, cookie := d.U64(), d.U64(), d.U64(), d.U64(), d.U64(), d.U64()
	s, p := openTestOSD(t)
	<-p.identities
	id := <-p.identities
	if d.Done() != nil || len(addresses) != 1 || len(id.Addresses) != 1 || addresses[0].Endpoint.Port() != id.Addresses[0].Endpoint.Port() || peer != target || target != id.Target ||
		name != id.Name || seq == 0 || id.GlobalSeq == 0 ||
		supported != id.Supported || required != id.Required || flags != id.Flags || cookie == 0 || id.Cookie == 0 {
		t.Fatal("native identity differs", id)
	}
	ctx := daemontest.Bounded(t)
	local, err := s.Command(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)})
	if err != nil {
		t.Fatal(err)
	}
	pg, err := s.PGCommand(ctx, osd.CommandPG{Primary: 3, Pool: 7, Seed: 10}, ceph.Command{JSON: []byte(`{"prefix":"query","pgid":"7.a"}`), Input: []byte("input")})
	var denied *ceph.CommandError
	if !errors.As(err, &denied) || denied.Code != -cephEACCES {
		t.Fatal(err)
	}
	check := func(name string, m message.Message) {
		t.Helper()
		m.Sequence, m.AckSequence = 1, 3
		want := proof.Fixtures.Messages[name]
		if len(want) != 4 {
			t.Fatal("missing vector", name)
		}
		for i, b := range m.Segments() {
			if hex.EncodeToString(b) != want[i] {
				t.Fatalf("%s segment %d differs: %x, want %s", name, i, b, want[i])
			}
		}
	}
	check("request1", <-p.requests)
	check("request2", <-p.requests)
	for name, got := range map[string]osd.CommandResult{"reply1": local, "reply2": pg} {
		m, err := command.CommandReplyFor(ceph.TellCommandMessage, got.Submission.Transaction, got.Result, 4096)
		if err != nil {
			t.Fatal(err)
		}
		check(name, m)
	}
}
