package cephx

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"os"
	"path/filepath"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// osdServiceExchange is one OSD-service exchange of
// internal/proto/osd/testdata/osd-role-native-provenance.json: a native
// CephXTicketHandler authorizer for osd.3 under OSD service secret 7, the
// native cephx_verify_authorizer's rounds in both modes, its first-round
// refusals, and tickets it admits that a stock OSD judges afterwards.
type osdServiceExchange struct {
	nativeExchange
	Admitted map[string]struct {
		Authorizer  string `json:"authorizer"`
		Nonce       uint64 `json:"nonce"`
		CapsLength  int    `json:"caps_length"`
		CapsDecode  bool   `json:"caps_decode"`
		ExpiresSecs int64  `json:"expires"`
	} `json:"admitted"`
}

// osdServiceVectors loads the OSD-role provenance (written by
// tools/osd_role_native_encoder.py, see internal/proto/osd) and checks its
// producers.
func osdServiceVectors(t *testing.T) map[string]osdServiceExchange {
	t.Helper()
	var proof struct {
		Commit       string                     `json:"ceph_commit"`
		Image        string                     `json:"image"`
		Architecture string                     `json:"build_architecture"`
		Wrapper      string                     `json:"wrapper_sha256"`
		Driver       string                     `json:"build_driver_sha256"`
		Bootstrap    map[string]string          `json:"bootstrap_sources_sha256"`
		Verifier     bool                       `json:"native_verifier_checked"`
		Loader       bool                       `json:"matching_native_loader_verified"`
		Fixtures     map[string]json.RawMessage `json:"fixtures"`
	}
	raw, err := os.ReadFile(filepath.Join("..", "proto", "osd", "testdata", "osd-role-native-provenance.json"))
	if err != nil || json.Unmarshal(raw, &proof) != nil {
		t.Fatal("native provenance", err)
	}
	if proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" ||
		proof.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" ||
		proof.Architecture != "x86_64" || !proof.Verifier || !proof.Loader {
		t.Fatal("pinned native provenance missing")
	}
	producers := map[string]string{"osd_role_native_encoder.cc": proof.Wrapper, "osd_role_native_encoder.py": proof.Driver}
	for _, path := range []string{"mon_ping_native_encoder.py", "mon_ping_native_encoder.cc"} {
		producers[path] = proof.Bootstrap[path]
	}
	for path, want := range producers {
		b, err := os.ReadFile(filepath.Join("..", "..", "tools", path))
		if err != nil {
			t.Fatal(err)
		}
		if sum := sha256.Sum256(b); hex.EncodeToString(sum[:]) != want {
			t.Fatal("producer differs from retained proof", path)
		}
	}
	out := map[string]osdServiceExchange{}
	for _, name := range []string{"exchange-aes256k", "exchange-aes"} {
		var e osdServiceExchange
		if err := json.Unmarshal(proof.Fixtures[name], &e); err != nil {
			t.Fatal(name, err)
		}
		out[name] = e
	}
	return out
}

// TestOSDServiceVerifierMatchesTheNativeVerifier repeats each native OSD
// service exchange with the Go verifier for the OSD service: the native
// authorizer is challenged, the native client's response admitted with the
// native reply's plaintext and connection secret, and the ticket names
// osd.3 with its caps.
//
//spec:vector OSD daemon control and heartbeat
func TestOSDServiceVerifierMatchesTheNativeVerifier(t *testing.T) {
	for name, e := range osdServiceVectors(t) {
		service, session := nativeKey(t, e.ServiceKey), nativeKey(t, e.SessionKey)
		lookup := func(id uint64) (Key, bool) { return service, id == 7 }
		for mode, m := range map[string]nativeExchangeMode{"secure": e.Secure, "crc": e.CRC} {
			secure := mode == "secure"
			v := NewServiceVerifier(ceph.EntityTypeOSD, lookup, ServiceOptions{Secure: secure})
			// The verifier draws the challenge, the challenge's aes256k
			// confounder, the connection secret and the reply's confounder.
			var confounder []byte
			if e.KeyType == AES256K {
				confounder = make([]byte, 16)
			}
			random := binary.LittleEndian.AppendUint64(nil, m.ServerChallenge)
			random = append(random, confounder...)
			random = append(random, nativeHex(t, m.ConnectionSecret)...)
			random = append(random, confounder...)
			v.random = bytes.NewReader(random)
			challenge, done, err := v.Verify(nativeHex(t, e.Authorizer))
			if err != nil || done {
				t.Fatal(name, mode, "first round", err)
			}
			goPlain, err := session.Open(usageAuthorizeChallenge, challenge)
			nativePlain, nerr := session.Open(usageAuthorizeChallenge, nativeHex(t, m.Challenge))
			if err != nil || nerr != nil || !bytes.Equal(goPlain, nativePlain) {
				t.Fatal(name, mode, "challenge plaintext differs", err, nerr)
			}
			reply, done, err := v.Verify(nativeHex(t, m.Response))
			if err != nil || !done {
				t.Fatal(name, mode, "native response refused", err)
			}
			for _, r := range [][]byte{reply, nativeHex(t, m.Reply)} {
				d := wire.NewDecoder(r)
				plain, err := session.Open(usageAuthorizeReply, d.Bytes())
				want := wire.Encoder{}
				if secure {
					want.U8(2)
					want.U64(e.Nonce + 1)
					want.Bytes(nativeHex(t, m.ConnectionSecret))
				} else {
					want.U8(1)
					want.U64(e.Nonce + 1)
				}
				if err != nil || d.Done() != nil || !bytes.Equal(plain, want.Data) {
					t.Fatal(name, mode, "reply plaintext", err)
				}
			}
			ticket, _ := v.Ticket()
			if ticket.EntityType != ceph.EntityTypeOSD || ticket.EntityID != "3" || ticket.GlobalID != 4242 || ticket.SecretID != 7 || ticket.Caps != "allow profile osd" {
				t.Fatalf("%s %s: ticket %+v", name, mode, ticket)
			}
			if !bytes.Equal(v.ConnectionSecret(), nativeHex(t, m.ConnectionSecret)) {
				t.Fatal(name, mode, "connection secret")
			}
		}
	}
}

// TestOSDServiceVerifierRefusalsAndAdmissionsFollowNative runs the Go OSD
// service verifier on the authorizers the native verifier refused in its
// first round (another service, an unknown secret ID, a ticket sealed with
// another rotating secret) and on tickets it admitted. An expired ticket
// and an empty caps blob pass the first round as natively: the verifier
// judges neither, and the consumer's Authorize sees the ticket's expiry and
// its caps ("" without allow_all; a stock OSD's
// ms_handle_fast_authentication refuses such a peer). Caps that are present
// but do not decode as one string, which native admits and the stock OSD
// then refuses, are refused here already.
//
//spec:vector OSD daemon control and heartbeat
func TestOSDServiceVerifierRefusalsAndAdmissionsFollowNative(t *testing.T) {
	refused := map[string]AuthorizerRefusal{"service_mgr": RefusedService, "unknown_secret": RefusedUnknownSecret, "other_rotating_secret": RefusedTicket}
	for name, e := range osdServiceVectors(t) {
		service := nativeKey(t, e.ServiceKey)
		lookup := func(id uint64) (Key, bool) { return service, id == 7 }
		if len(e.Refusals) != len(refused) || len(e.Admitted) != 3 {
			t.Fatal(name, "native case set")
		}
		for c, r := range e.Refusals {
			v := NewServiceVerifier(ceph.EntityTypeOSD, lookup, ServiceOptions{Secure: true})
			if _, _, err := v.Verify(nativeHex(t, r.Authorizer)); refusalOf(t, err) != refused[c] {
				t.Errorf("%s %s: %v", name, c, err)
			}
		}
		for c, a := range e.Admitted {
			v := NewServiceVerifier(ceph.EntityTypeOSD, lookup, ServiceOptions{Secure: true})
			_, done, err := v.Verify(nativeHex(t, a.Authorizer))
			switch c {
			case "expired", "empty_caps":
				// The ticket is published only after the second round; the
				// first round is where native and Go judge the ticket.
				if err != nil || done {
					t.Fatal(name, c, "refused", err)
				}
				if c == "expired" && (a.ExpiresSecs != 1600000000 || !a.CapsDecode) {
					t.Fatal(name, c, "native case", a.ExpiresSecs)
				}
				if c == "empty_caps" && (a.CapsLength != 0 || a.CapsDecode) {
					t.Fatal(name, c, "native case", a.CapsLength)
				}
			case "undecodable_caps":
				if a.CapsDecode || refusalOf(t, err) != RefusedCaps {
					t.Fatal(name, c, err)
				}
			default:
				t.Fatal(name, "unexpected case", c)
			}
		}
	}
}
