package mgr

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

type osdScript struct {
	identities chan peertest.Identity
	requests   chan message.Message
	reported   []ceph.Address // client address in the HELLO of each connection
}

func (p *osdScript) serve(c net.Conn, reported ceph.Address) error {
	defer cleanuptest.Close(c)
	var hello uint8
	r, w, err := clienttest.Authenticate(c, clienttest.Peer{Role: uint8(ceph.EntityTypeOSD), ID: 3, ClientID: 4242, ServerFeatures: policy.MGROSDFeatures,
		HelloEntity: func(e uint8) { hello = e }, ClientIdent: func(i peertest.Identity) { p.identities <- i }, Payload: clienttest.HelloReporting(reported)})
	if err != nil {
		return err
	}
	if hello != uint8(ceph.EntityTypeMgr) {
		return errors.New("expected MGR hello")
	}
	for seq := uint64(1); ; {
		frame, err := r.Read()
		if err != nil {
			return err
		}
		if frame.Tag != transport.Message {
			continue
		}
		m, err := transport.DecodeMessage(frame)
		if err != nil {
			return err
		}
		p.requests <- m
		if seq == 3 {
			return nil
		}
		result := ceph.Result{Data: []byte("output")}
		if seq == 2 {
			result = ceph.Result{Code: -cephEACCES, Message: "denied"}
		}
		reply, err := command.CommandReplyFor(m.Type, m.Transaction, result, 4096)
		if err != nil {
			return err
		}
		reply.Sequence = seq
		if err := w.Write(transport.MessageFrame(reply)); err != nil {
			return err
		}
		seq++
	}
}

func openTestOSD(t *testing.T) (*OSDSession, *osdScript) {
	t.Helper()
	f := daemontest.NewFakeMon(t)
	o := mgrOptions(f)
	mon := o.DialContext
	p := &osdScript{identities: make(chan peertest.Identity, 2), requests: make(chan message.Message, 3), reported: []ceph.Address{
		{Type: 2, Endpoint: netip.MustParseAddrPort("198.51.100.1:4711")}, {Type: 2, Endpoint: netip.MustParseAddrPort("203.0.113.1:4711")}}}
	var dials int
	o.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != "192.0.2.1:6804" {
			return mon(ctx, network, addr)
		}
		c, peer := net.Pipe()
		reported := p.reported[dials]
		dials++
		peertest.Run(t, peer, func() error { return p.serve(peer, reported) })
		return c, nil
	}
	ctx := daemontest.Bounded(t)
	d, err := Dial(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanuptest.Close(d) })
	target := osd.Target{ID: 4, Address: "192.0.2.1:6804"}
	if _, err = d.OpenOSD(ctx, target); !errors.Is(err, messenger.ErrPeerIdentity) {
		t.Fatal("wrong target", err)
	}
	target.ID = 3
	s, err := d.OpenOSD(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	if s.Generation() != 1 || s.Features() != policy.MGROSDFeatures || s.Target() != target {
		t.Fatal("unexpected OSD session")
	}
	return s, p
}

//spec:unit MGR to OSD
func TestMGROSDSessionCarriesCommands(t *testing.T) {
	s, p := openTestOSD(t)
	ctx := daemontest.Bounded(t)
	first, id := <-p.identities, <-p.identities
	if len(first.Addresses) != 1 || id.Name != 4242 || id.Flags != 0 || id.Cookie == 0 || id.GlobalSeq <= first.GlobalSeq || id.Supported != policy.MGROSDFeatures || id.Required != policy.MGROSDRequiredFeatures || len(id.Addresses) != 1 || id.Addresses[0].Endpoint.Port() != 0 || id.Addresses[0].Nonce == 0 || id.Addresses[0].Nonce != first.Addresses[0].Nonce {
		t.Fatalf("ident %+v", id)
	}
	// Only a client keeps one address (messenger.DialConfig.SharedAddress).
	for i, presented := range []ceph.Address{first.Addresses[0], id.Addresses[0]} {
		if presented.Endpoint.Addr() != p.reported[i].Endpoint.Addr() {
			t.Fatalf("daemon connection %d presented %v, its peer reported %v", i, presented, p.reported[i])
		}
	}
	local := ceph.Command{JSON: []byte(`{"prefix":"status"}`)}
	query := ceph.Command{JSON: []byte(`{"prefix":"query","pgid":"7.a"}`), Input: []byte("input")}
	pg := osd.CommandPG{Primary: 3, Pool: 7, Seed: 10}
	_, a := s.Command(ctx, query)
	_, b := s.PGCommand(ctx, pg, local)
	wrong := pg
	wrong.Primary++
	_, c := s.PGCommand(ctx, wrong, query)
	for _, err := range []error{a, b, c} {
		if !errors.Is(err, osd.ErrCommandTarget) || !errors.Is(err, messenger.ErrNotSent) {
			t.Fatal(err)
		}
	}
	got, err := s.Command(ctx, local)
	if err != nil || string(got.Data) != "output" || got.Submission.Transaction != 1 || got.Submission.GlobalID != 4242 || got.Submission.OSD != 3 {
		t.Fatal(got, err)
	}
	got, err = s.PGCommand(ctx, pg, query)
	var denied *ceph.CommandError
	if !errors.As(err, &denied) || denied.Code != -cephEACCES || got.Code != -cephEACCES || got.Message != "denied" || got.Submission.Transaction != 2 || got.Submission.PG == nil || *got.Submission.PG != pg {
		t.Fatal(got, err)
	}
	got, err = s.Command(ctx, local)
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &unknown) || got.Submission.Transaction != 3 || errors.Is(err, messenger.ErrNotSent) {
		t.Fatal(got, err)
	}
	for tid := uint64(1); tid <= 3; tid++ {
		if m := <-p.requests; m.Transaction != tid || m.Type != ceph.TellCommandMessage {
			t.Fatal(m)
		}
	}
	if _, err = s.Command(ctx, local); !errors.Is(err, ErrPeerExpired) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal(err)
	}
}
