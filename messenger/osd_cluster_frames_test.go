package messenger

import (
	"bytes"
	"encoding/hex"
	"errors"
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestOSDClusterFrameTranscripts exercises the identification phase after
// authentication under the OSD cluster lossless_peer policy. The nine CRC
// control frames in mon-role-native-provenance.json have no role field.
// Reuse their Ceph v20.2.4 FrameAssembler bytes with the same fixed masks,
// addresses and cookies. CLIENT_IDENT and SERVER_IDENT both name the same
// sender in those vectors, so they exercise opposite directions. Follow-up
// frames with new sequences or random cookies are checked between Go peers.
// This does not test authentication, cluster feature selection or secure mode.
//
//spec:vector OSD daemon peering and replication messages
func TestOSDClusterFrameTranscripts(t *testing.T) {
	const (
		cc    = 0x1111222233334444
		sc    = 0x5555666677778888
		limit = 1 << 16
	)
	masks := AcceptPeerFeatures{0x3f01cfbffffdffff, 0x0401020002040000}
	self := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}
	peer := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.9:3300")}
	frames := monRoleNativeFrames(t)
	check := func(t *testing.T, name string, got []byte) transport.Frame {
		t.Helper()
		want, err := hex.DecodeString(frames[name])
		if err != nil || len(want) == 0 || !bytes.Equal(got, want) {
			t.Fatalf("%s: Go %x, native %x", name, got, want)
		}
		f, err := transport.NewReader(bytes.NewReader(want), limit).Read()
		if err != nil {
			t.Fatal(name, err)
		}
		return f
	}
	encode := func(t *testing.T, f transport.Frame) []byte {
		t.Helper()
		var b bytes.Buffer
		if err := transport.NewWriter(&b, limit).Write(f); err != nil {
			t.Fatal(err)
		}
		return b.Bytes()
	}
	endpoint := func(t *testing.T, addr ceph.Address) *Lossless {
		t.Helper()
		r, err := NewLossless(LosslessConfig{Self: uint8(ceph.EntityTypeOSD), PeerType: uint8(ceph.EntityTypeOSD), Name: 7, Addresses: []ceph.Address{addr},
			Supported: testPeerFeatures, Required: testPeerRequiredFeatures, Mode: CRCMode,
			HandshakeLimit: limit, MessageLimit: limit, Policy: PeerNoReset, Dial: noDial, Authenticator: noAuthenticator})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(r.Close)
		r.config.Supported, r.config.Required = masks.Supported, masks.Required
		return r
	}
	// No transports are installed. The test owns both endpoints throughout.
	link := func(r *Lossless, target ceph.Address) *Link {
		l := r.newLinkLocked([]ceph.Address{target})
		l.state, l.clientCookie, l.serverCookie = linkConnecting, cc, sc
		l.identity.Generation, l.established = 1, true
		l.inSeq, l.outSeq, l.connectSeq = 41, 41, 3
		return l
	}
	channel := &authenticatedChannel{}
	t.Run("server_ident", func(t *testing.T) {
		a := acceptor{policy: AcceptPolicy{ServerID: 7, Addresses: []ceph.Address{self}},
			peer: AcceptedPeer{ServerGlobalSeq: 13}, masks: masks, claim: &linkClaim{serverCookie: sc}}
		raw := encode(t, transport.Frame{Tag: transport.ServerIdent, Segments: [][]byte{a.serverIdentPayload()}})
		l := link(endpoint(t, peer), self)
		l.serverCookie = 0
		_, tr, err := l.answer(l.attempt, check(t, "server_ident", raw), channel)
		if err != nil || tr == nil {
			t.Fatal("server identification", err)
		}
		l.commitLocked()
		if l.serverCookie != sc || l.peerGlobalSeq != 13 || l.identity.PeerID != 7 {
			t.Fatalf("server cookie %x identity %+v", l.serverCookie, l.identity)
		}
	})
	prepare := func(t *testing.T, name string) (*Lossless, *Link, *Link, string) {
		t.Helper()
		target := peer
		if name == "wait" {
			// The endpoint with the lower address keeps its outgoing attempt.
			target.Endpoint = netip.MustParseAddrPort("192.0.2.9:3299")
		}
		c, s := endpoint(t, self), endpoint(t, target)
		out := link(c, target)
		var in *Link
		if name != "reset_full" {
			in = link(s, self)
			in.state = linkStandby
		}
		c.instance.globalSeq.Store(11)
		want := "reconnect"
		switch name {
		case "retry":
			in.connectSeq = 4
		case "retry_global":
			in.peerGlobalSeq = 17
		case "wait":
			in.state = linkConnecting
		case "reset_partial":
			in.clientCookie++
		case "restart", "race", "race_after_full", "race_after_partial":
			want = "client_ident"
			c.instance.globalSeq.Store(10)
			out.serverCookie, out.established, out.identity.Generation = 0, false, 0
			out.admitting, out.attempt = true, 1
			out.inSeq, out.outSeq, out.connectSeq = 0, 0, 0
			switch name {
			case "race_after_full", "race_after_partial":
				// While this side re-identifies after a reset, the
				// other side starts its own independent dial.
				in.state, in.clientCookie = linkConnecting, cc+1
				if f, err := in.firstFrame(in.attempt); err != nil || f.Tag != transport.SessionReconnect {
					t.Fatal("expected reconnect", err)
				}
				reset, payload := "reset_partial", byte(0)
				if name == "race_after_full" {
					reset, payload = "reset_full", 1
				}
				raw := encode(t, transport.Frame{Tag: transport.SessionReset, Segments: [][]byte{{payload}}})
				f, tr, err := in.answer(in.attempt, check(t, reset, raw), channel)
				if err != nil || tr != nil || f.Tag != transport.ClientIdent || in.serverCookie != 0 ||
					in.clientCookie == cc || in.identity.Generation != 2 {
					t.Fatal("expected competing identification after reset", in.State(), err)
				}
			case "race":
				// Both sides are dialing for the first time.
				in.state, in.clientCookie, in.serverCookie = linkConnecting, cc+1, 0
				in.established, in.identity.Generation = false, 0
				in.admitting, in.attempt = true, 1
				in.inSeq, in.outSeq, in.connectSeq = 0, 0, 0
				if f, err := in.firstFrame(1); err != nil || f.Tag != transport.ClientIdent {
					t.Fatal("simultaneous dial", err)
				}
			case "restart":
				in.clientCookie++
			}
		}
		return s, out, in, want
	}
	for _, name := range []string{"reconnect_ok", "retry", "retry_global", "wait", "reset_full", "reset_partial", "restart", "race", "race_after_full", "race_after_partial"} {
		t.Run(name, func(t *testing.T) {
			s, out, in, want := prepare(t, name)
			first, err := out.firstFrame(out.attempt)
			if err != nil {
				t.Fatal(err)
			}
			request := check(t, want, encode(t, first))
			var reply bytes.Buffer
			a := acceptor{policy: AcceptPolicy{Addresses: s.config.Addresses, Lossless: []*Lossless{s},
				CheckIdentity: func(AcceptedPeer) error { return nil }},
				masks: masks, peer: AcceptedPeer{PeerType: uint8(ceph.EntityTypeOSD)},
				r: transport.NewReader(&bytes.Buffer{}, limit), w: transport.NewWriter(&reply, limit)}

			if want == "reconnect" {
				resumed, err := a.reconnectLossless(wire.NewDecoder(request.Segments[0]))
				if name == "wait" {
					if !errors.Is(err, ErrLosslessRace) || !a.refused {
						t.Fatal("race not refused", err)
					}
				} else if err != nil || a.refused {
					t.Fatal("reconnect", err)
				}
				if resumed {
					if err := a.write(transport.SessionReconnectOK, u64Payload(a.claim.inSeq)); err != nil {
						t.Fatal(err)
					}
				}
				var tr *Transport
				request, tr, err = out.answer(out.attempt, check(t, name, reply.Bytes()), channel)
				if name == "wait" {
					if !errors.Is(err, ErrLinkWait) || tr != nil {
						t.Fatal("WAIT did not stop dial", err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				if resumed {
					if tr == nil || !out.pending.resume || out.pending.peerSeq != 41 {
						t.Fatal("missing resume", out.pending)
					}
					out.commitLocked()
					if out.resumes != 1 || out.identity.Generation != 1 {
						t.Fatal("resume changed generation")
					}
					return
				}
				if tr != nil {
					t.Fatal("premature connection")
				}
			}
			a.r = transport.NewReader(bytes.NewReader(encode(t, request)), limit)
			if err := a.identify(); err != nil || a.refused {
				t.Fatal("continuation", err)
			}
			if name == "retry" || name == "retry_global" {
				if a.claim == nil || !a.claim.resume || a.claim.link != in ||
					(name == "retry" && in.connectSeq != 5) || (name == "retry_global" && in.peerGlobalSeq != 18) {
					t.Fatal("retry failed to resume with the next sequence")
				}
				return
			}
			if name == "reset_partial" || name == "reset_full" {
				if out.identity.Generation != 2 || out.serverCookie != 0 || out.connectSeq != 0 || out.inSeq != 0 {
					t.Fatal("reset did not start a new session", out.State())
				}
			}
			claim, _, err := s.clientIdent(a.peer, 0, 0)
			if err != nil || claim == nil || claim.fresh != (name == "reset_full") ||
				claim.link.identity.PeerRestarted != (name == "restart" || name == "reset_partial") {
				t.Fatalf("client identification %+v: %v", claim, err)
			}
			if name == "race" && (claim.attempt == 1 || !claim.admits || in.identity.Generation != 1) {
				t.Fatal("incoming connection did not supersede the outgoing attempt")
			}
			if claim.link.identity.PeerRestarted && (in.identity.Generation != 2 || in.clientCookie != cc) {
				t.Fatal("restart did not replace the peer cookie and generation")
			}
			if name == "reset_full" {
				if a.peer.PeerCookie == 0 || a.peer.PeerCookie == cc || out.resets != 1 {
					t.Fatal("full reset kept session")
				}
			} else if name == "race_after_full" || name == "race_after_partial" {
				if claim.link != in || in.identity.Generation != 2 || in.clientCookie != cc ||
					(name == "race_after_full" && in.resets != 1) || (name == "race_after_partial" && in.resets != 0) {
					t.Fatal("incoming dial did not take over the pending generation", in.State())
				}
			} else if a.peer.PeerCookie != cc || out.resets != 0 || claim.link != in || in.resets != 0 {
				t.Fatal("lost session on continuation")
			}
		})
	}
}
