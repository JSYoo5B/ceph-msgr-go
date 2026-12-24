package cephx

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// MON-role native vectors (testdata/mon-role-native-provenance.json).
//
// The native wrapper (tools/mon_role_native_encoder.cc) runs native Ceph
// v20.2.4 code against this file's oracle: a test binary of this package
// started by the wrapper with TestMonRoleNativeOracle, which answers one
// line per request through two FIFOs. Every Go object the oracle creates
// draws all its randomness (session keys, nonces, challenges, connection
// secrets and aes256k confounders) from monRoleStream(label) and uses the
// fixed clock monRoleNow, so the same requests produce the same bytes. The
// wrapper records each request line, the oracle's answer and what native
// code did with it (verified, opened, refused). TestMonRoleNativeTranscript
// replays every recorded request through the same dispatcher and requires
// the recorded answer byte for byte, so the native verdicts recorded for
// those bytes hold for the current Go code. Keys are the synthetic
// constants of monRoleKey, shared with the wrapper.

// monRoleNow is the oracle's clock: 2026-01-01T00:00:00Z.
var monRoleNow = time.Unix(1767225600, 0)

// monRoleTicketTTL keeps self-built tickets valid when native code checks
// them against its own clock (until 2076).
const monRoleTicketTTL = 50 * 365 * 24 * time.Hour

// monRoleStream is a deterministic random stream: SHA-256 of the label and
// a counter.
type monRoleStream struct {
	label   string
	counter uint64
	buf     []byte
}

func newMonRoleStream(label string) *monRoleStream { return &monRoleStream{label: label} }

func (s *monRoleStream) Read(p []byte) (int, error) {
	for n := 0; n < len(p); {
		if len(s.buf) == 0 {
			h := sha256.New()
			h.Write([]byte(s.label))
			h.Write(binary.LittleEndian.AppendUint64(nil, s.counter))
			s.counter++
			s.buf = h.Sum(nil)
		}
		c := copy(p[n:], s.buf)
		s.buf = s.buf[c:]
		n += c
	}
	return len(p), nil
}

// monRoleKey is the synthetic key of kind filled with fill, as the
// wrapper's key(type, fill, length).
func monRoleKey(kind uint16, fill byte) Key {
	n := 16
	if kind == AES256K {
		n = 32
	}
	return Key{kind: kind, secret: bytes.Repeat([]byte{fill}, n)}
}

func monRoleKind(name string) (uint16, error) {
	switch name {
	case "aes":
		return AES, nil
	case "aes256k":
		return AES256K, nil
	}
	return 0, fmt.Errorf("key type %q", name)
}

// The constants shared with the wrapper.
const (
	monRoleMonSecretFill   = 0x41
	monRoleMgrSecretFill   = 0x51
	monRoleMgrSecretID     = 9
	monRoleClientFill      = 0x61
	monRoleDaemonFill      = 0x66
	monRoleAuthSecretID    = 2
	monRoleAuthSecretFill  = 0x62
	monRoleServiceFillBase = 0x63 // MON 0x63, OSD 0x64, MGR 0x65
)

// monRoleKeyServer is the oracle's KeyServer: client.admin (caps "allow *"
// for MON, OSD and MGR) and mgr.x (mon caps "allow profile mgr", osd and mgr
// caps "allow *", rotating MGR secrets 4, 5 and 6), the AUTH secret 2 and
// the MON, OSD and MGR service secrets 3, 4 and 5. New global IDs start at
// 4101.
type monRoleKeyServer struct {
	kind   uint16
	mu     sync.Mutex
	nextID uint64
}

func (k *monRoleKeyServer) StartSession(e ceph.EntityName, id uint64) (uint64, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if id == 0 {
		k.nextID++
		id = 4100 + k.nextID
	}
	return id, nil
}
func (k *monRoleKeyServer) Entity(e ceph.EntityName) (MonEntitySecrets, bool) {
	switch e {
	case ceph.EntityName{Type: 8, ID: "admin"}:
		return MonEntitySecrets{Secret: monRoleKey(k.kind, monRoleClientFill)}, true
	case ceph.EntityName{Type: ceph.EntityTypeMgr, ID: "x"}:
		return MonEntitySecrets{Secret: monRoleKey(k.kind, monRoleDaemonFill)}, true
	}
	return MonEntitySecrets{}, false
}
func (k *monRoleKeyServer) UsedPendingKey(ceph.EntityName) {}
func (k *monRoleKeyServer) ServiceSecret(service uint32) (MonServiceSecret, bool) {
	switch service {
	case ceph.EntityTypeAuth:
		return MonServiceSecret{ID: monRoleAuthSecretID, Secret: monRoleKey(k.kind, monRoleAuthSecretFill), TTL: 12 * time.Hour}, true
	case ceph.EntityTypeMon:
		return MonServiceSecret{ID: 3, Secret: monRoleKey(k.kind, monRoleServiceFillBase), TTL: time.Hour}, true
	case ceph.EntityTypeOSD:
		return MonServiceSecret{ID: 4, Secret: monRoleKey(k.kind, monRoleServiceFillBase+1), TTL: time.Hour}, true
	case ceph.EntityTypeMgr:
		return MonServiceSecret{ID: 5, Secret: monRoleKey(k.kind, monRoleServiceFillBase+2), TTL: time.Hour}, true
	}
	return MonServiceSecret{}, false
}
func (k *monRoleKeyServer) ServiceSecretByID(service uint32, id uint64) (Key, bool) {
	s, ok := k.ServiceSecret(service)
	return s.Secret, ok && s.ID == id
}
func (k *monRoleKeyServer) Caps(e ceph.EntityName, service uint32) (bool, string, bool) {
	if _, ok := k.Entity(e); !ok {
		return false, "", false
	}
	known := service == ceph.EntityTypeMon || service == ceph.EntityTypeOSD || service == ceph.EntityTypeMgr
	if e.Type == ceph.EntityTypeMgr && service == ceph.EntityTypeMon {
		return false, "allow profile mgr", true
	}
	return false, "allow *", known
}
func (k *monRoleKeyServer) Rotating(e ceph.EntityName) (RotatingSecrets, bool) {
	if e != (ceph.EntityName{Type: ceph.EntityTypeMgr, ID: "x"}) {
		return RotatingSecrets{}, false
	}
	var set RotatingSecrets
	for i := uint64(4); i <= 6; i++ {
		set.Keys = append(set.Keys, RotatingKey{ID: i, Key: monRoleKey(k.kind, byte(0x70+i)), Expires: time.Unix(1767225600+int64(i)*3600, 0)})
	}
	set.MaxVersion = 6
	return set, true
}

// monRoleOracle holds the objects of one oracle run.
type monRoleOracle struct {
	authorizer *Authorizer
	verifier   *ServiceVerifier
	server     *MonAuthServer
}

func monRoleHex(p []byte) string {
	if len(p) == 0 {
		return "-"
	}
	return hex.EncodeToString(p)
}

func monRoleUnhex(s string) ([]byte, error) {
	if s == "-" {
		return nil, nil
	}
	return hex.DecodeString(s)
}

// monRoleError is the stable token of a refusal.
func monRoleError(err error) string {
	var auth *AuthorizerError
	var mon *MonAuthError
	switch {
	case errors.As(err, &auth):
		return "err authorizer:" + strings.ReplaceAll(string(auth.Reason), " ", "_")
	case errors.As(err, &mon):
		return "err code:" + strconv.Itoa(int(mon.Code))
	case errors.Is(err, ErrIntegrity):
		return "err integrity"
	}
	return "err other"
}

// dispatch answers one request line.
func (o *monRoleOracle) dispatch(line string) string {
	f := strings.Fields(line)
	if len(f) == 0 {
		return "err request"
	}
	arg := func(i int) []byte {
		if i >= len(f) {
			return nil
		}
		p, _ := monRoleUnhex(f[i])
		return p
	}
	verifierAnswer := func(reply []byte, done bool, err error) string {
		if err != nil {
			return monRoleError(err)
		}
		if !done {
			return "ok 0 " + monRoleHex(reply)
		}
		t, _ := o.verifier.Ticket()
		return fmt.Sprintf("ok 1 %s %s %d %t %s %s", monRoleHex(reply), entityLabel(t.EntityType, t.EntityID), t.GlobalID, t.AllowAll,
			monRoleHex([]byte(t.Caps)), monRoleHex(o.verifier.ConnectionSecret()))
	}
	switch {
	case (f[0] == "peer_build" || f[0] == "mgr_build") && (len(f) == 3 || len(f) == 4 && f[3] == "explicit_caps"):
		kind, err := monRoleKind(f[2])
		if err != nil {
			return "err request"
		}
		random := newMonRoleStream(f[1])
		// Three-field requests replay v20.2.4 receipts verbatim.
		ticket := AuthorizerTicket{AllowAll: true, TTL: monRoleTicketTTL}
		if len(f) == 4 {
			ticket = AuthorizerTicket{Caps: "allow *", TTL: monRoleTicketTTL}
		}
		if f[0] == "peer_build" {
			o.authorizer, err = newSelfAuthorizer(random, monRoleNow, ceph.EntityTypeMon, monRoleKey(kind, monRoleMonSecretFill), allOnesSecretID, ticket)
		} else {
			o.authorizer, err = newSelfAuthorizer(random, monRoleNow, ceph.EntityTypeMgr, monRoleKey(kind, monRoleMgrSecretFill), monRoleMgrSecretID, ticket)
		}
		if err != nil {
			return monRoleError(err)
		}
		p, err := o.authorizer.Payload(nil)
		if err != nil {
			return monRoleError(err)
		}
		return "ok " + monRoleHex(p)
	case f[0] == "more" && len(f) == 2 && o.authorizer != nil:
		p, err := o.authorizer.Payload(arg(1))
		if err != nil {
			return monRoleError(err)
		}
		return "ok " + monRoleHex(p)
	case f[0] == "finish" && len(f) == 3 && o.authorizer != nil:
		secret, err := o.authorizer.Finish(arg(2), f[1] == "1")
		if err != nil {
			return monRoleError(err)
		}
		return "ok " + monRoleHex(secret)
	case f[0] == "peer_verify" && len(f) == 5:
		kind, err := monRoleKind(f[2])
		if err != nil {
			return "err request"
		}
		secret := monRoleKey(kind, monRoleMonSecretFill)
		o.verifier = NewMonPeerVerifier(func() (Key, bool) { return secret, true }, f[3] == "1")
		o.verifier.random = newMonRoleStream(f[1])
		return verifierAnswer(o.verifier.Verify(arg(4)))
	case f[0] == "svc_verify" && len(f) == 6:
		kind, err := monRoleKind(f[3])
		services := map[string]uint32{"osd": ceph.EntityTypeOSD, "mgr": ceph.EntityTypeMgr}
		service, ok := services[f[2]]
		if err != nil || !ok {
			return "err request"
		}
		keys := &monRoleKeyServer{kind: kind}
		o.verifier = NewServiceVerifier(service, func(id uint64) (Key, bool) { return keys.ServiceSecretByID(service, id) }, ServiceOptions{Secure: f[4] == "1"})
		o.verifier.random = newMonRoleStream(f[1])
		return verifierAnswer(o.verifier.Verify(arg(5)))
	case f[0] == "verify_more" && len(f) == 2 && o.verifier != nil:
		return verifierAnswer(o.verifier.Verify(arg(1)))
	case f[0] == "mon_server" && len(f) == 4:
		kind, err := monRoleKind(f[2])
		if err != nil {
			return "err request"
		}
		o.server = NewMonAuthServer(&monRoleKeyServer{kind: kind}, MonAuthOptions{Secure: f[3] == "1", InsecureReclaim: false})
		o.server.random, o.server.now = newMonRoleStream(f[1]), func() time.Time { return monRoleNow }
		return "ok"
	case f[0] == "mon_verify" && len(f) == 2 && o.server != nil:
		reply, done, err := o.server.Verify(arg(1))
		if err != nil {
			return monRoleError(err)
		}
		if !done {
			return "ok 0 " + monRoleHex(reply)
		}
		t, _ := o.server.Ticket()
		return fmt.Sprintf("ok 1 %s %s %d %s %s", monRoleHex(reply), entityLabel(t.EntityType, t.EntityID), t.GlobalID, o.server.GlobalIDStatus(),
			monRoleHex(o.server.ConnectionSecret()))
	case f[0] == "mon_handle" && len(f) == 2 && o.server != nil:
		reply, status := o.server.Handle(arg(1))
		return fmt.Sprintf("ok %d %s", status, monRoleHex(reply))
	}
	return "err request"
}

func entityLabel(kind uint32, id string) string {
	names := map[uint32]string{ceph.EntityTypeMon: "mon", ceph.EntityTypeOSD: "osd", ceph.EntityTypeMDS: "mds", ceph.EntityTypeMgr: "mgr", 8: "client", ceph.EntityTypeAuth: "auth"}
	return names[kind] + "." + id
}

// TestMonRoleNativeOracle is the oracle the native wrapper starts; it
// runs only with CEPH_MSGR_MON_ROLE_ORACLE_IN and _OUT naming its FIFOs.
func TestMonRoleNativeOracle(t *testing.T) {
	in, out := os.Getenv("CEPH_MSGR_MON_ROLE_ORACLE_IN"), os.Getenv("CEPH_MSGR_MON_ROLE_ORACLE_OUT")
	if in == "" || out == "" {
		t.Skip("started only by tools/mon_role_native_encoder.cc")
	}
	r, err := os.Open(in)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(r)
	w, err := os.OpenFile(out, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(w)
	o := &monRoleOracle{}
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 1<<20), 1<<20)
	for scanner.Scan() {
		if _, err := fmt.Fprintln(w, o.dispatch(scanner.Text())); err != nil {
			t.Fatal(err)
		}
	}
}

// monRoleStep is one recorded request, the oracle's answer and what
// native code did with it.
type monRoleStep struct {
	Request string `json:"request"`
	Answer  string `json:"answer"`
	Native  string `json:"native"`
}

type monRoleProvenance struct {
	Commit       string            `json:"ceph_commit"`
	Image        string            `json:"image"`
	Architecture string            `json:"build_architecture"`
	Wrapper      string            `json:"wrapper_sha256"`
	Driver       string            `json:"build_driver_sha256"`
	Bootstrap    map[string]string `json:"bootstrap_sources_sha256"`
	Loader       bool              `json:"matching_native_loader_verified"`
	Fixtures     struct {
		Exchanges map[string][]monRoleStep `json:"exchanges"`
		Refusals  map[string][]monRoleStep `json:"refusals"`
		Frames    map[string]string        `json:"frames"`
	} `json:"fixtures"`
}

// MonRoleVectors loads testdata/mon-role-native-provenance.json. Regenerate
// on a Linux amd64 Docker host: build this package's test binary for
// linux/amd64 (CGO_ENABLED=0 go test -c -o <dir>/cephx.test ./internal/cephx),
// put copies of tools/mon_role_native_encoder.{py,cc} and
// tools/native_builder.py, native_env.py, ceph_releases.json and
// native_features.{h,py} in a writable directory mounted at /tools, the binary
// at /oracle and a cache or empty directory at /work:
//
//	docker run --rm -v <tools>:/tools -v <work>:/work -v <dir>:/oracle \
//	  quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9 \
//	  python3 /tools/mon_role_native_encoder.py --work /work \
//	  --wrapper /tools/mon_role_native_encoder.cc --oracle /oracle/cephx.test
//
// The last JSON line of its output is the provenance file (stored
// indented).
func monRoleVectors(t *testing.T) monRoleProvenance {
	t.Helper()
	var proof monRoleProvenance
	raw, err := os.ReadFile(filepath.Join("..", "cephx", "testdata", "mon-role-native-provenance.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &proof); err != nil {
		t.Fatal(err)
	}
	if proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" ||
		proof.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" ||
		proof.Architecture != "x86_64" || !proof.Loader || len(proof.Wrapper) != 64 || len(proof.Driver) != 64 || len(proof.Bootstrap) != len(prototest.EncoderInputs) {
		t.Fatal("MON-role native provenance identity")
	}
	producers := map[string]string{"mon_role_native_encoder.cc": proof.Wrapper, "mon_role_native_encoder.py": proof.Driver}
	for _, path := range prototest.EncoderInputs {
		producers[path] = proof.Bootstrap[path]
	}
	for path, want := range producers {
		if prototest.EncoderDigest(t, filepath.Join("..", "..", "tools", path)) != want {
			t.Fatal("producer differs from the recorded vectors", path)
		}
	}
	return proof
}

// monRoleExchanges are the recorded exchanges and the native verdict each
// must end with.
var monRoleExchanges = map[string]string{
	"native-peer-authorizer-aes256k-secure": "reply verified",
	"native-peer-authorizer-aes256k-crc":    "reply verified",
	"native-peer-authorizer-aes-secure":     "reply verified",
	"native-peer-authorizer-aes-crc":        "reply verified",
	"go-peer-authorizer-aes256k-secure":     "secret matches",
	"go-peer-authorizer-aes256k-crc":        "secret matches",
	"go-peer-authorizer-aes-secure":         "secret matches",
	"go-peer-authorizer-aes-crc":            "secret matches",
	"go-mgr-authorizer-aes256k":             "secret matches",
	"go-mgr-authorizer-aes":                 "secret matches",
	"auth-mode-mon-aes256k":                 "rotating opened",
	"auth-mode-mon-aes":                     "rotating opened",
}

// TestMonRoleNativeTranscript replays every recorded oracle request and
// requires the recorded answer, and checks the native verdict of each
// exchange.
//
//spec:vector MON daemon role
func TestMonRoleNativeTranscript(t *testing.T) {
	proof := monRoleVectors(t)
	if len(proof.Fixtures.Exchanges) != len(monRoleExchanges) {
		t.Fatalf("exchanges %d, want %d", len(proof.Fixtures.Exchanges), len(monRoleExchanges))
	}
	o := &monRoleOracle{}
	for name, want := range monRoleExchanges {
		steps, ok := proof.Fixtures.Exchanges[name]
		if !ok || len(steps) == 0 {
			t.Fatal("missing exchange", name)
		}
		for i, step := range steps {
			if got := o.dispatch(step.Request); got != step.Answer {
				t.Fatalf("%s step %d (%s): answer differs\nGo:       %.200s\nrecorded: %.200s", name, i, step.Request, got, step.Answer)
			}
			if !strings.HasPrefix(step.Answer, "ok") {
				t.Fatalf("%s step %d: Go refused %s", name, i, step.Answer)
			}
		}
		if last := steps[len(steps)-1].Native; last != want {
			t.Fatalf("%s: native verdict %q, want %q", name, last, want)
		}
	}
}

// The oracle's own requests close among Go objects: a Go-built MON-peer
// authorizer through the Go verifier, and the same lines answer the same.
func TestMonRoleOracleIsDeterministic(t *testing.T) {
	for _, kind := range []string{"aes", "aes256k"} {
		run := func() []string {
			o := &monRoleOracle{}
			var answers []string
			ask := func(line string) []string {
				a := o.dispatch(line)
				answers = append(answers, a)
				f := strings.Fields(a)
				if len(f) == 0 || f[0] != "ok" {
					t.Fatalf("%s: %s", line, a)
				}
				return f
			}
			// The verifier keeps its own state; a second oracle object
			// plays it so one authorizer and one verifier coexist.
			v := &monRoleOracle{}
			first := ask("peer_build b-" + kind + " " + kind)[1]
			va := v.dispatch("peer_verify v-" + kind + " " + kind + " 1 " + first)
			answers = append(answers, va)
			challenge := strings.Fields(va)[2]
			second := ask("more " + challenge)[1]
			done := strings.Fields(v.dispatch("verify_more " + second))
			answers = append(answers, strings.Join(done, " "))
			if done[1] != "1" || done[3] != "mon." || done[4] != "0" {
				t.Fatalf("%s: verify %v", kind, done)
			}
			secret := ask("finish 1 " + done[2])[1]
			if secret != done[7] {
				t.Fatalf("%s: connection secret differs", kind)
			}
			return answers
		}
		a, b := run(), run()
		if strings.Join(a, "\n") != strings.Join(b, "\n") {
			t.Fatalf("%s: oracle answers are not reproducible", kind)
		}
	}
}

// monRoleRefusals are the recorded refusals: the answer the Go side must
// give to the last request, and the native verdict on the same input
// ("refused" for an authorizer native cephx_verify_authorizer or the native
// caps decode refused; "refused <code>" for a native CephxServiceHandler
// return code, which Go must match).
var monRoleRefusals = map[string]string{
	"wrong-mon-key-aes256k":  "err authorizer:ticket_does_not_decrypt_or_decode",
	"wrong-mon-key-aes":      "err authorizer:ticket_does_not_decrypt_or_decode",
	"all-ones-osd-aes256k":   "err authorizer:all-ones_secret_ID_is_not_admitted",
	"caps-encoding-aes256k":  "err authorizer:malformed_authenticated_caps",
	"truncated-authorizer":   "err authorizer:malformed_authorizer",
	"unknown-entity-aes256k": "err code:-13",
	"truncated-request":      "err code:-1",
}

// TestMonRoleNativeRefusals replays every recorded refusal: the Go side
// refuses the input native code refused, with the native return code where
// native has one.
//
//spec:vector MON daemon role
func TestMonRoleNativeRefusals(t *testing.T) {
	proof := monRoleVectors(t)
	if len(proof.Fixtures.Refusals) != len(monRoleRefusals) {
		t.Fatalf("refusals %d, want %d", len(proof.Fixtures.Refusals), len(monRoleRefusals))
	}
	o := &monRoleOracle{}
	for name, want := range monRoleRefusals {
		steps, ok := proof.Fixtures.Refusals[name]
		if !ok || len(steps) == 0 {
			t.Fatal("missing refusal", name)
		}
		for i, step := range steps {
			if got := o.dispatch(step.Request); got != step.Answer {
				t.Fatalf("%s step %d (%.80s): answer differs\nGo:       %.200s\nrecorded: %.200s", name, i, step.Request, got, step.Answer)
			}
		}
		last := steps[len(steps)-1]
		if last.Answer != want {
			t.Fatalf("%s: Go answer %q, want %q", name, last.Answer, want)
		}
		code, coded := strings.CutPrefix(want, "err code:")
		switch {
		case coded && last.Native != "refused "+code:
			t.Fatalf("%s: native %q, Go code %s", name, last.Native, code)
		case !coded && !strings.HasPrefix(last.Native, "refused"):
			t.Fatalf("%s: native %q", name, last.Native)
		}
	}
}
