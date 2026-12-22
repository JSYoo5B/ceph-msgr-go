package control_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestCephServiceKeyEpochIntegration checks held and cold client
// authentication after service-key disposal for the configured epoch cycles.
//
//scenario:suite mon-mgr.aes.ip4.auth-epoch-1 key=aes service=aes family=4 stress= auth_epoch=1
//scenario:suite mon-mgr.aes256k.ip6.auth-epoch-1 key=aes256k service=aes256k family=6 stress= auth_epoch=1
//scenario:covers Messenger/CephX
//fixture:isolated wipes the rotating service keys each cycle and advances the auth epoch; nothing restores it
func TestCephServiceKeyEpochIntegration(t *testing.T) {
	if os.Getenv("CEPH_MSGR_TEST_AUTH_EPOCH") != "1" {
		t.Skip("requires an isolated service-key disposal fixture")
	}
	cycles, err := authEpochCycles(os.Getenv("CEPH_MSGR_TEST_AUTH_EPOCH_CYCLES"))
	if err != nil {
		t.Fatal(err)
	}
	// The CI default of two cycles keeps the one-minute fixture deadline.
	admin, ctx := fixtureClient(t, max(time.Minute, time.Duration(cycles)*30*time.Second))
	trace := newEpochTrace(t)
	heldContext := context.WithValue(ctx, client.AuthTraceContextKey{}, trace.hooks("held"))
	coldContext := context.WithValue(ctx, client.AuthTraceContextKey{}, trace.hooks("cold"))
	options := controltest.NativeOptions(t)
	dial := options.DialContext
	var managerDials atomic.Int32
	heldDials, coldDials := &epochDialHistory{}, &epochDialHistory{}
	options.DialContext = epochObservedDial(dial, heldDials, &managerDials)
	coldOptions := controltest.NativeOptions(t)
	coldDial := coldOptions.DialContext
	coldOptions.DialContext = epochObservedDial(coldDial, coldDials, nil)
	held, err := control.Dial(heldContext, options)
	if err != nil {
		t.Fatalf("authenticate held client: %q", fmt.Sprint(err))
	}
	defer cleanuptest.Close(held)
	if err := held.WaitMgrReady(ctx); err != nil {
		t.Fatalf("establish MGR before service-key disposal: %q", fmt.Sprint(err))
	}
	cold, err := control.Dial(coldContext, coldOptions)
	if err != nil {
		t.Fatalf("authenticate cold client: %q", fmt.Sprint(err))
	}
	defer cleanuptest.Close(cold)
	// Cached observations remain distinct from the linked selection/write trace
	// below. Secret IDs may be
	// reused after a wipe; equality alone never identifies the key generation.
	logState := func(cycle int, role, phase string, c *control.Client, history *epochDialHistory, before, renewed []byte) {
		t.Helper()
		observation := observeEpochAuth(client.Of(c), before, renewed)
		installedTickets := trace.ticketReferences(client.Of(c).SnapshotAuth())
		installedJSON, err := json.Marshal(installedTickets)
		if err != nil {
			t.Fatal("encode secret-free ticket installation references")
		}
		encoded, err := json.Marshal(observation)
		if err != nil {
			t.Fatal("encode non-secret authentication observation")
		}
		t.Logf("service-key cached observation cycle=%d client=%s phase=%s state=%s installed-ticket-references=%s MON-dials=%v", cycle, role, phase, encoded, installedJSON, history.snapshot())
	}
	heldInitial, coldInitial := held.Snapshot(), cold.Snapshot()
	if heldInitial.GlobalID == 0 || coldInitial.GlobalID == 0 || coldInitial.Manager.Ready || managerDials.Load() != 1 {
		t.Fatal("fixture did not establish one held and one cold MGR client")
	}

	type serverMap struct {
		Epoch     uint32  `json:"epoch"`
		AuthEpoch *uint32 `json:"auth_epoch"`
	}
	queryMap := func() serverMap {
		t.Helper()
		result, err := admin.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"mon dump","format":"json"}`)})
		var m serverMap
		if err != nil || result.Code != 0 || json.Unmarshal(result.Data, &m) != nil || m.Epoch == 0 || m.AuthEpoch == nil {
			t.Fatalf("query current Tentacle authentication epoch: %q", fmt.Sprint(err))
		}
		return m
	}
	previous := queryMap()
	for cycle := 1; cycle <= cycles; cycle++ {
		trace.beginCycle(cycle)
		// Use a newly authenticated cold client in each cycle. Its first MGR
		// handshake must use the replacement ticket, not an existing session.
		if cycle > 1 {
			_ = cold.Close()
			coldDials = &epochDialHistory{}
			coldOptions.DialContext = epochObservedDial(coldDial, coldDials, nil)
			cold, err = control.Dial(coldContext, coldOptions)
			if err != nil {
				t.Fatalf("authenticate next cold client: %q", fmt.Sprint(err))
			}
			defer cleanuptest.Close(cold)
		}
		oldHeld, oldCold := held.Snapshot(), cold.Snapshot()
		heldBeforeBlob := client.Of(held).SnapshotAuth().Tickets[ceph.EntityTypeMgr].Blob
		coldBeforeBlob := client.Of(cold).SnapshotAuth().Tickets[ceph.EntityTypeMgr].Blob
		logState(cycle, "held", "before-wipe", held, heldDials, heldBeforeBlob, nil)
		logState(cycle, "cold", "before-wipe", cold, coldDials, coldBeforeBlob, nil)
		for _, s := range []control.State{oldHeld, oldCold} {
			if time.Until(s.AuthTicket.RenewAfter) < time.Minute || time.Until(s.MgrTicket.RenewAfter) < time.Minute {
				t.Fatal("fixture tickets are too short to distinguish epoch notification from scheduled renewal")
			}
		}
		heldDialsBefore, coldDialsBefore := len(heldDials.snapshot()), len(coldDials.snapshot())
		wipeAt := time.Now()
		result, err := admin.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"auth wipe-rotating-service-keys"}`)})
		if err != nil || result.Code != 0 {
			// The mutation is submitted once. Never hide an uncertain result
			// by issuing another wipe in a new session.
			t.Fatalf("dispose rotating service keys once: %q", fmt.Sprint(err))
		}
		current := queryMap()
		if current.Epoch <= previous.Epoch || *current.AuthEpoch <= *previous.AuthEpoch {
			t.Fatal("successful service-key disposal did not advance server MonMap/authentication epochs")
		}
		renew, cancel := context.WithTimeout(ctx, 15*time.Second)
		for i, client := range []*control.Client{held, cold} {
			before := []control.State{oldHeld, oldCold}[i]
			state := clienttest.AwaitState(t, renew, client.Snapshot, func(s control.State) bool {
				return s.Monitor.Ready && s.Monitor.MapEpoch >= current.Epoch && s.AuthTicket.Expires.After(before.AuthTicket.Expires) && s.MgrTicket.Expires.After(before.MgrTicket.Expires)
			})
			if state.GlobalID != before.GlobalID || state.AuthRejection != nil || !time.Now().Before(before.AuthTicket.RenewAfter) || !time.Now().Before(before.MgrTicket.RenewAfter) {
				t.Fatal("epoch renewal lost identity, rejected the retained proof, or waited for scheduled renewal", state)
			}
		}
		cancel()
		heldRenewalDials, coldRenewalDials := heldDials.snapshot()[heldDialsBefore:], coldDials.snapshot()[coldDialsBefore:]
		heldRenewedBlob := client.Of(held).SnapshotAuth().Tickets[ceph.EntityTypeMgr].Blob
		coldRenewedBlob := client.Of(cold).SnapshotAuth().Tickets[ceph.EntityTypeMgr].Blob
		logState(cycle, "held", "after-renewal", held, heldDials, heldBeforeBlob, heldRenewedBlob)
		logState(cycle, "cold", "after-renewal", cold, coldDials, coldBeforeBlob, coldRenewedBlob)
		if err := held.WaitMgrReady(ctx); err != nil || managerDials.Load() != 1 {
			t.Fatalf("service-key disposal replaced an authenticated held MGR connection: dials=%d error=%q", managerDials.Load(), fmt.Sprint(err))
		}
		state := held.Snapshot()
		if state.Manager.GlobalID != heldInitial.Manager.GlobalID || state.Manager.Name != heldInitial.Manager.Name {
			t.Fatal("service-key disposal unexpectedly changed the active manager")
		}
		if err := fixtureRecoveryRead(ctx, held, true); err != nil {
			t.Fatalf("held MGR after service-key disposal: %q", fmt.Sprint(err))
		}
		// Daemon rotating secrets arrive in a separate CephX exchange. Tie
		// the independent CLI probes to the new local MON epochs and this
		// exact MGR identity before the one Go cold handshake. An
		// unpinned CLI read alone can use a different MON's service ticket.
		gate, stop := context.WithTimeout(ctx, 20*time.Second)
		identity := fmt.Sprintf("%s %d %d %d", state.Manager.Name, state.Manager.GlobalID, current.Epoch, *current.AuthEpoch)
		err = testcluster.ControlDaemon(gate, os.Getenv("CEPH_MSGR_CONTROL_DIR"), "verify", "service-keys", identity)
		stop()
		if err != nil {
			t.Fatalf("independent MGR replacement-key readiness: %q", fmt.Sprint(err))
		}
		if err := held.WaitMgrReady(ctx); err != nil {
			t.Fatalf("held MGR after replacement-key readiness: %q", fmt.Sprint(err))
		}
		state = held.Snapshot()
		if state.Manager.GlobalID != heldInitial.Manager.GlobalID || state.Manager.Name != heldInitial.Manager.Name || managerDials.Load() != 1 {
			t.Fatalf("replacement-key readiness changed the held MGR: name=%s global-id=%d dials=%d", state.Manager.Name, state.Manager.GlobalID, managerDials.Load())
		}
		logState(cycle, "held", "before-cold-first-MGR", held, heldDials, heldBeforeBlob, heldRenewedBlob)
		logState(cycle, "cold", "before-first-MGR", cold, coldDials, coldBeforeBlob, coldRenewedBlob)
		expectedTicket := client.Of(cold).SnapshotAuth().Tickets[ceph.EntityTypeMgr]
		join, stopJoin := context.WithTimeout(ctx, 5*time.Second)
		expectedInstall, joinErr := trace.waitReference(join, expectedTicket)
		stopJoin()
		if joinErr != nil || expectedInstall.Cycle != cycle || expectedInstall.AuthEpoch < *current.AuthEpoch {
			t.Fatal("renewed cold ticket lacks this cycle's authenticated issuer-session provenance")
		}
		logAttempts := func(attempts []epochMgrAttempt) {
			data, err := json.Marshal(attempts)
			if err != nil {
				t.Fatal("encode secret-free authorizer provenance")
			}
			t.Logf("service-key consumer auth provenance cycle=%d attempts=%s; cached epochs are observations; native verifier-cache equality unavailable", cycle, data)
		}
		soak := authEpochSoakRecord{Cycle: cycle, MonEpoch: current.Epoch, AuthEpoch: *current.AuthEpoch,
			ColdIssuer: expectedInstall.IssuerFixtureRole, ColdIssuerEndpoint: expectedInstall.IssuerEndpoint,
			ColdIssuerAuthEpoch: expectedInstall.AuthEpoch, ColdRenewalMonDials: coldRenewalDials, HeldRenewalMonDials: heldRenewalDials,
			ColdWipeToInstalledMS: float64(expectedInstall.InstalledAt.Sub(wipeAt).Microseconds()) / 1000, WipeSentAt: wipeAt.UTC()}
		if heldTicket, ok := trace.reference(client.Of(held).SnapshotAuth().Tickets[ceph.EntityTypeMgr]); ok {
			soak.HeldIssuer = heldTicket.IssuerFixtureRole
			soak.HeldWipeToInstalledMS = float64(heldTicket.InstalledAt.Sub(wipeAt).Microseconds()) / 1000
		}
		readyErr := cold.WaitMgrReady(ctx)
		attempts := trace.snapshot("cold", cycle)
		soak.recordFirstMgr(attempts)
		// WaitMgrReady can retry. Keep the first completed failure even when a
		// later handshake succeeds or the readiness context expires.
		if readyErr != nil || len(attempts) > 0 && !attempts[0].HandshakeCompleted {
			collectEpochAuthBundle(t, freezeEpochAuthFailure(t, cycle, time.Now(), cold.Snapshot(), held.Snapshot(), attempts, trace.ticketReferences(client.Of(cold).SnapshotAuth()), readyErr))
		}
		logAuthEpochSoak(t, soak)
		logAttempts(attempts)
		if readyErr != nil {
			logState(cycle, "cold", "first-MGR-rejected", cold, coldDials, coldBeforeBlob, coldRenewedBlob)
			t.Fatalf("cold MGR with replacement service ticket: %q", fmt.Sprint(readyErr))
		}
		// This profile measures the first cold handshake. A later successful
		// attempt must not turn an earlier rejection or uncertain write into a pass.
		if len(attempts) != 1 || !epochAttemptMatches(attempts[0], expectedInstall, cycle, state.Manager.Name, state.Manager.GlobalID) ||
			!attempts[0].AuthDoneVerified || !attempts[0].HandshakeCompleted {
			t.Fatal("cold MGR lacks one first renewed-ticket selection/encoding/completed-write handshake")
		}
		logState(cycle, "cold", "first-MGR-accepted", cold, coldDials, coldBeforeBlob, coldRenewedBlob)
		if err := fixtureRecoveryRead(ctx, cold, true); err != nil {
			t.Fatalf("cold MGR command after service-key disposal: %q", fmt.Sprint(err))
		}
		t.Logf("service-key disposal cycle=%d server-map-epoch=%d auth-epoch=%d retained-client-id=%d held-MGR-dials=%d; cold MGR authenticated before scheduled renewal", cycle, current.Epoch, *current.AuthEpoch, heldInitial.GlobalID, managerDials.Load())
		previous = current
	}
}

// epochAuthObservation contains only non-secret metadata. Every cached field
// except the displayed endpoint is copied in one client-lock critical section.
// Endpoint is read afterward from that same held-session object because custom
// RemoteAddr implementations must not run while holding the product lock.
// Neither observation phase nor SecretID proves issuance/install/key generation
// or the exact authorizer used by a subsequent call.
type epochAuthObservation struct {
	ObservedAt                 time.Time `json:"observed_at"`
	ClientID                   uint64    `json:"client_id"`
	MonEpoch                   uint32    `json:"mon_epoch"`
	AuthEpoch                  uint32    `json:"auth_epoch"`
	MonSessionPresent          bool      `json:"mon_session_present"`
	MonAdmitted                bool      `json:"mon_admitted"`
	MonEndpoint                string    `json:"mon_endpoint"`
	MgrEpoch                   uint32    `json:"mgr_epoch"`
	MgrName                    string    `json:"mgr_name"`
	MgrID                      uint64    `json:"mgr_id"`
	MgrAvailable               bool      `json:"mgr_available"`
	MgrSessionPresent          bool      `json:"mgr_session_present"`
	AuthRejected               bool      `json:"auth_rejected"`
	AuthSecretID               uint64    `json:"auth_secret_id"`
	AuthExpires                time.Time `json:"auth_expires"`
	AuthRenewAfter             time.Time `json:"auth_renew_after"`
	MgrSecretID                uint64    `json:"mgr_secret_id"`
	MgrCipher                  uint16    `json:"mgr_cipher"`
	MgrExpires                 time.Time `json:"mgr_expires"`
	MgrRenewAfter              time.Time `json:"mgr_renew_after"`
	MgrBlobSameBefore          bool      `json:"mgr_blob_same_before"`
	MgrRenewedReferencePresent bool      `json:"mgr_renewed_reference_present"`
	MgrBlobSameRenewed         bool      `json:"mgr_blob_same_renewed"`
}

func observeEpochAuth(core *client.Core, before, renewed []byte) epochAuthObservation {
	core.Mu.Lock()
	auth, mgr := core.Auth.Tickets[ceph.EntityTypeAuth], core.Auth.Tickets[ceph.EntityTypeMgr]
	mon := core.Mon
	result := epochAuthObservation{
		ObservedAt: time.Now().UTC(), ClientID: core.Auth.GlobalID,
		MonEpoch: core.MonMap.Epoch, AuthEpoch: core.MonMap.AuthEpoch,
		MonSessionPresent: mon != nil, MonAdmitted: !core.Closed && core.AuthErr == nil && core.MonReady && mon != nil,
		MgrEpoch: core.MgrMap.Epoch, MgrName: core.MgrMap.Name, MgrID: core.MgrMap.GlobalID,
		MgrAvailable: core.MgrMap.Available, MgrSessionPresent: core.Mgr != nil, AuthRejected: core.AuthErr != nil,
		AuthSecretID: auth.SecretID, AuthExpires: auth.Expires, AuthRenewAfter: auth.RenewAfter,
		MgrSecretID: mgr.SecretID, MgrCipher: mgr.Key.Type(), MgrExpires: mgr.Expires, MgrRenewAfter: mgr.RenewAfter,
		MgrBlobSameBefore: bytes.Equal(mgr.Blob, before), MgrRenewedReferencePresent: renewed != nil,
		MgrBlobSameRenewed: renewed != nil && bytes.Equal(mgr.Blob, renewed),
	}
	core.Mu.Unlock()
	if mon != nil {
		if endpoint := mon.RemoteAddr(); endpoint != nil {
			result.MonEndpoint = endpoint.String()
		}
	}
	return result
}

// authEpochCycles parses the local soak cycle count. CI uses the default two.
func authEpochCycles(value string) (int, error) {
	if value == "" {
		return 2, nil
	}
	cycles, err := strconv.Atoi(value)
	if err != nil || cycles < 1 || cycles > 1000 || strconv.Itoa(cycles) != value {
		return 0, fmt.Errorf("CEPH_MSGR_TEST_AUTH_EPOCH_CYCLES=%q must be an integer from 1 to 1000", value)
	}
	return cycles, nil
}

// authEpochSoakRecord is one secret-free per-cycle summary for soak analysis.
// Dial lists are MON roles successfully dialed after the wipe was sent and
// before both clients installed renewed tickets; a renewal past the MON's key
// refresh barrier shows as an additional dial of the same MON. Durations are
// local observations from sending the wipe to the trace's installation hook.
type authEpochSoakRecord struct {
	Cycle                 int       `json:"cycle"`
	MonEpoch              uint32    `json:"server_mon_epoch"`
	AuthEpoch             uint32    `json:"server_auth_epoch"`
	WipeSentAt            time.Time `json:"wipe_sent_at"`
	ColdIssuer            string    `json:"cold_issuer_role"`
	ColdIssuerEndpoint    string    `json:"cold_issuer_endpoint"`
	ColdIssuerAuthEpoch   uint32    `json:"cold_issuer_cached_auth_epoch"`
	ColdRenewalMonDials   []string  `json:"cold_renewal_mon_dials"`
	ColdWipeToInstalledMS float64   `json:"cold_wipe_to_installed_ms"`
	HeldIssuer            string    `json:"held_issuer_role"`
	HeldRenewalMonDials   []string  `json:"held_renewal_mon_dials"`
	HeldWipeToInstalledMS float64   `json:"held_wipe_to_installed_ms"`
	FirstMgr              string    `json:"cold_first_mgr"`
	FirstMgrAttempts      int       `json:"cold_first_mgr_attempts"`
	FirstMgrOutcome       string    `json:"cold_first_mgr_outcome"`
	FirstMgrCode          int32     `json:"cold_first_mgr_refusal_code,omitempty"`
}

func (s *authEpochSoakRecord) recordFirstMgr(attempts []epochMgrAttempt) {
	s.FirstMgrAttempts = len(attempts)
	s.FirstMgr = "refused_or_failed"
	if len(attempts) > 0 {
		first := attempts[0]
		s.FirstMgrOutcome, s.FirstMgrCode = first.Outcome, first.RefusalCode
		if first.HandshakeCompleted {
			s.FirstMgr = "ready"
		}
	}
}

func logAuthEpochSoak(t *testing.T, record authEpochSoakRecord) {
	t.Helper()
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal("encode soak record")
	}
	t.Logf("service-key soak record %s", data)
}

type epochDialHistory struct {
	mu       sync.Mutex
	monitors []string
}

func (h *epochDialHistory) record(role string) {
	if role != "mon.a" && role != "mon.b" && role != "mon.c" {
		return
	}
	h.mu.Lock()
	h.monitors = append(h.monitors, role)
	h.mu.Unlock()
}
func (h *epochDialHistory) snapshot() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.monitors...)
}
func epochObservedDial(dial func(context.Context, string, string) (net.Conn, error), h *epochDialHistory, managerDials *atomic.Int32) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := dial(ctx, network, endpoint)
		if err == nil {
			_, role, _ := testcluster.SplitPeer(endpoint)
			h.record(role)
			if managerDials != nil && (role == "mgr.a" || role == "mgr.b") {
				managerDials.Add(1)
			}
		}
		return conn, err
	}
}

func containsEpochSecret(data []byte, secret string) bool {
	return bytes.Contains(data, []byte(secret)) || bytes.Contains(data, []byte(base64.StdEncoding.EncodeToString([]byte(secret))))
}

func TestEpochEncodedSecret(t *testing.T) {
	const secret = "synthetic-ticket"
	data, err := json.Marshal([]byte(secret))
	if err != nil || !containsEpochSecret(data, secret) {
		t.Fatal("missed JSON byte slice", err)
	}
}

func TestEpochAuthObservationDoesNotRetainSecrets(t *testing.T) {
	old := []byte("never-log-old-ticket")
	replacement := []byte("never-log-replacement-ticket")
	c := &client.Core{Auth: &cephx.Client{GlobalID: 42, Tickets: map[uint32]cephx.Ticket{
		ceph.EntityTypeAuth: {SecretID: 5, Blob: []byte("never-log-auth-proof"), Expires: time.Unix(400, 0), RenewAfter: time.Unix(300, 0)},
		ceph.EntityTypeMgr:  {SecretID: 2, Blob: replacement, Expires: time.Unix(400, 0), RenewAfter: time.Unix(300, 0)},
	}}, MonMap: maps.Mon{Epoch: 7, AuthEpoch: 11}, MgrMap: cephmaps.Mgr{Epoch: 8, Name: "a", GlobalID: 99, Available: true}}
	got := observeEpochAuth(c, old, replacement)
	if got.MgrBlobSameBefore || !got.MgrBlobSameRenewed || !got.MgrRenewedReferencePresent || got.MgrSecretID != 2 || got.AuthSecretID != 5 || got.AuthEpoch != 11 || got.MonEpoch != 7 || got.ClientID != 42 || got.MgrID != 99 {
		t.Fatal("non-secret observation lost provenance fields")
	}
	data, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{string(old), string(replacement), "never-log-auth-proof"} {
		if containsEpochSecret(data, secret) {
			t.Fatal("observation contains secret ticket/proof bytes")
		}
	}
	// The observation owns no credential slices: changing the original ticket
	// cannot alter a completed record or retain its mutable byte storage.
	replacement[0] = 'X'
	after, _ := json.Marshal(got)
	if !bytes.Equal(data, after) {
		t.Fatal("observation aliases private credential storage")
	}
	withoutRenewed := observeEpochAuth(c, c.Auth.Tickets[ceph.EntityTypeMgr].Blob, nil)
	if !withoutRenewed.MgrBlobSameBefore || withoutRenewed.MgrBlobSameRenewed || withoutRenewed.MgrRenewedReferencePresent {
		t.Fatal("missing renewed reference was reported as a match")
	}
}

func TestAuthEpochCyclesDefaultAndBounds(t *testing.T) {
	for value, want := range map[string]int{"": 2, "1": 1, "2": 2, "300": 300, "1000": 1000} {
		if got, err := authEpochCycles(value); err != nil || got != want {
			t.Fatalf("authEpochCycles(%q) = %d, %v; want %d", value, got, err, want)
		}
	}
	for _, value := range []string{"0", "1001", "-1", "+3", "03", " 3", "x"} {
		if _, err := authEpochCycles(value); err == nil {
			t.Fatalf("authEpochCycles(%q) accepted", value)
		}
	}
}

func TestEpochDialHistoriesAreIndependentAndOwned(t *testing.T) {
	held, cold := &epochDialHistory{}, &epochDialHistory{}
	held.record("mon.a")
	cold.record("mon.b")
	held.record("mgr.a")
	first := held.snapshot()
	first[0] = "caller-changed"
	if got := held.snapshot(); len(got) != 1 || got[0] != "mon.a" {
		t.Fatal("held history aliases caller or retained a non-MON role")
	}
	if got := cold.snapshot(); len(got) != 1 || got[0] != "mon.b" {
		t.Fatal("cold history mixed with held history")
	}
}

func TestEpochAuthObservationKeepsConcurrentFieldsConsistent(t *testing.T) {
	c := &client.Core{Auth: &cephx.Client{GlobalID: 100, Tickets: map[uint32]cephx.Ticket{}}, MgrMap: cephmaps.Mgr{GlobalID: 200}}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		for epoch := uint32(1); epoch <= 256; epoch++ {
			c.Mu.Lock()
			c.Auth.GlobalID = uint64(100 + epoch)
			c.MonMap.Epoch, c.MonMap.AuthEpoch = epoch, epoch
			c.MgrMap.Epoch, c.MgrMap.GlobalID = epoch, uint64(200+epoch)
			c.Auth.Tickets[ceph.EntityTypeMgr] = cephx.Ticket{SecretID: uint64(epoch), Blob: []byte("private-ticket-not-retained")}
			c.Mu.Unlock()
		}
	}()
	for i := 0; i < 256; i++ {
		got := observeEpochAuth(c, nil, nil)
		if got.MonEpoch != got.AuthEpoch || got.MgrEpoch != got.AuthEpoch || got.ClientID != uint64(100+got.AuthEpoch) || got.MgrID != uint64(200+got.AuthEpoch) || got.MgrSecretID != uint64(got.AuthEpoch) {
			t.Fatal("concurrent observation combined different cached generations")
		}
	}
	<-finished
}

// epochTrace keeps only metadata and keyed, run-local labels. Receipt identity
// means successful local parse, not issuance/key generation. The stock fixture
// does not expose the native MGR verifier cache; no equality with it is claimed.
type epochTrace struct {
	mu       sync.Mutex
	key      [32]byte
	cycle    atomic.Int64
	changed  chan struct{}
	installs map[any]epochTicketInstall
	attempts []*epochMgrAttempt
}

type epochTicketInstall struct {
	// InstalledAt is the local time the trace observed the installation.
	InstalledAt       time.Time `json:"installed_at"`
	Client            string    `json:"client"`
	Cycle             int       `json:"cycle"`
	Sequence          uint64    `json:"client_install_sequence"`
	Service           uint32    `json:"service"`
	ClientID          uint64    `json:"client_id"`
	SecretID          uint64    `json:"secret_id"`
	Expires           time.Time `json:"expires"`
	RenewAfter        time.Time `json:"renew_after"`
	BlobLabel         string    `json:"blob_run_hmac"`
	IssuerSession     string    `json:"authenticated_issuer_session_run_hmac"`
	IssuerEndpoint    string    `json:"issuer_connection_endpoint"`
	IssuerFixtureRole string    `json:"issuer_fixture_route_role"`
	MonEpoch          uint32    `json:"issuer_cached_mon_epoch"`
	AuthEpoch         uint32    `json:"issuer_cached_auth_epoch"`
}

type epochAuthWrite struct {
	Tag      uint8 `json:"tag"`
	Bytes    int   `json:"local_bytes_written"`
	Complete bool  `json:"local_frame_write_completed"`
}

type epochMgrAttempt struct {
	// Opaque receipt has no credential/key/blob fields and is never serialized.
	receipt            any
	finishedAt         time.Time
	Client             string              `json:"client"`
	Cycle              int                 `json:"cycle"`
	Attempt            uint64              `json:"attempt"`
	ClientID           uint64              `json:"selected_client_id"`
	SecretID           uint64              `json:"selected_secret_id"`
	SelectedBlob       string              `json:"selected_blob_run_hmac"`
	EncodedBlob        string              `json:"encoded_blob_run_hmac"`
	EncodedSame        bool                `json:"encoded_blob_matches_selection"`
	EncodedRounds      int                 `json:"encoded_rounds"`
	MgrName            string              `json:"selected_mgr_name"`
	MgrID              uint64              `json:"selected_mgr_gid"`
	MgrEpoch           uint32              `json:"selected_cached_mgr_epoch"`
	Endpoint           string              `json:"selected_mgr_endpoint"`
	Writes             []epochAuthWrite    `json:"protocol_writes"`
	AuthDoneVerified   bool                `json:"authorizer_auth_done_verified"`
	HandshakeCompleted bool                `json:"handshake_completed"`
	Outcome            string              `json:"handshake_outcome"`
	RefusalMethod      uint32              `json:"auth_refusal_method,omitempty"`
	RefusalCode        int32               `json:"auth_refusal_code,omitempty"`
	Install            *epochTicketInstall `json:"selected_ticket_install,omitempty"`
}

func newEpochTrace(t *testing.T) *epochTrace {
	t.Helper()
	r := &epochTrace{installs: make(map[any]epochTicketInstall), changed: make(chan struct{})}
	if _, err := rand.Read(r.key[:]); err != nil {
		t.Fatal("create run-local provenance label key")
	}
	return r
}

func (r *epochTrace) label(domain string, data []byte) string {
	h := hmac.New(sha256.New, r.key[:])
	h.Write([]byte(domain))
	h.Write([]byte{0})
	h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}
func (r *epochTrace) beginCycle(cycle int) {
	r.cycle.Store(int64(cycle))
}
func (r *epochTrace) hooks(owner string) *client.AuthTraceHooks {
	return &client.AuthTraceHooks{
		Cycle: &r.cycle,
		Installed: func(issuer client.AuthIssuerObservation, auth *cephx.Client) {
			installedAt := time.Now()
			_, role, _ := testcluster.SplitPeer(issuer.Endpoint)
			r.mu.Lock()
			defer r.mu.Unlock()
			sessionLabel := r.label("issuer-session", []byte(fmt.Sprintf("%s:%d:%d:%d:%p", owner, issuer.Cycle, issuer.Sequence, auth.GlobalID, issuer.Session)))
			for _, service := range []uint32{ceph.EntityTypeAuth, ceph.EntityTypeMgr, ceph.EntityTypeOSD} {
				ticket, ok := auth.Tickets[service]
				receipt := ticket.ReceiptIdentity()
				if !ok || receipt == nil {
					continue
				}
				if _, retained := r.installs[receipt]; retained {
					continue
				}
				r.installs[receipt] = epochTicketInstall{InstalledAt: installedAt, Client: owner, Cycle: issuer.Cycle, Sequence: issuer.Sequence, Service: service,
					ClientID: auth.GlobalID, SecretID: ticket.SecretID, Expires: ticket.Expires, RenewAfter: ticket.RenewAfter,
					BlobLabel: r.label("ticket-blob", ticket.Blob), IssuerSession: sessionLabel, IssuerEndpoint: issuer.Endpoint,
					IssuerFixtureRole: role, MonEpoch: issuer.MonMap.Epoch, AuthEpoch: issuer.MonMap.AuthEpoch}
			}
			close(r.changed)
			r.changed = make(chan struct{})
		},
		Manager: func(cycle int, auth *cephx.Client, target cephmaps.Mgr, address ceph.Address, underlying messenger.Authenticator) (messenger.Authenticator, func(error)) {
			ticket := auth.Tickets[ceph.EntityTypeMgr]
			r.mu.Lock()
			a := &epochMgrAttempt{receipt: ticket.ReceiptIdentity(), Client: owner, Cycle: cycle, Attempt: uint64(len(r.attempts) + 1),
				ClientID: auth.GlobalID, SecretID: ticket.SecretID, SelectedBlob: r.label("ticket-blob", ticket.Blob),
				MgrName: target.Name, MgrID: target.GlobalID, MgrEpoch: target.Epoch, Endpoint: connect.DialAddress(address), Outcome: "started"}
			r.attempts = append(r.attempts, a)
			r.mu.Unlock()
			wrapped := &epochTracedAuth{Authenticator: underlying, trace: r, attempt: a}
			return wrapped, func(err error) {
				r.mu.Lock()
				defer r.mu.Unlock()
				a.finishedAt = time.Now().UTC()
				a.HandshakeCompleted = err == nil
				a.Outcome = "transport_or_protocol_failure_acceptance_unknown"
				var refusal *ceph.AuthenticationError
				switch {
				case err == nil:
					a.Outcome = "authenticated_handshake_complete"
				case errors.As(err, &refusal):
					a.Outcome = "explicit_authentication_refusal"
					a.RefusalMethod, a.RefusalCode = refusal.Method, refusal.Code
				case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
					a.Outcome = "local_context_ended_acceptance_unknown"
				}
			}
		},
	}
}

type epochTracedAuth struct {
	messenger.Authenticator
	trace   *epochTrace
	attempt *epochMgrAttempt
}

func (a *epochTracedAuth) observeEncoded(payload []byte) {
	// Parse the fresh authorizer's plaintext envelope only, never decrypt or
	// retain its proof. No authorizer bytes are emitted or captured from a socket.
	d := wire.NewDecoder(payload)
	version, clientID, service := d.U8(), d.U64(), d.U32()
	ticketVersion, secretID, blob := d.U8(), d.U64(), d.Bytes()
	d.Bytes() // encrypted nonce proof: discarded without recording.
	valid := d.Done() == nil && version == 1 && ticketVersion == 1 && service == ceph.EntityTypeMgr
	label := a.trace.label("ticket-blob", blob)
	a.trace.mu.Lock()
	defer a.trace.mu.Unlock()
	match := valid && clientID == a.attempt.ClientID && secretID == a.attempt.SecretID && label == a.attempt.SelectedBlob
	if a.attempt.EncodedRounds == 0 {
		a.attempt.EncodedSame = match
	} else {
		a.attempt.EncodedSame = a.attempt.EncodedSame && match
	}
	a.attempt.EncodedRounds++
	a.attempt.EncodedBlob = label
}
func (a *epochTracedAuth) Initial() ([]byte, error) {
	p, err := a.Authenticator.Initial()
	if err == nil {
		a.observeEncoded(p)
	}
	return p, err
}
func (a *epochTracedAuth) More(p []byte) ([]byte, error) {
	out, err := a.Authenticator.More(p)
	if err == nil {
		a.observeEncoded(out)
	}
	return out, err
}
func (a *epochTracedAuth) Done(id uint64, p []byte, secret bool) (messenger.SessionKey, []byte, error) {
	key, out, err := a.Authenticator.Done(id, p, secret)
	a.trace.mu.Lock()
	a.attempt.AuthDoneVerified = err == nil
	a.trace.mu.Unlock()
	return key, out, err
}
func (a *epochTracedAuth) AuthWriteObserved(tag transport.Tag, n int, completed bool) {
	a.trace.mu.Lock()
	defer a.trace.mu.Unlock()
	a.attempt.Writes = append(a.attempt.Writes, epochAuthWrite{Tag: uint8(tag), Bytes: n, Complete: completed})
}

func (r *epochTrace) reference(ticket cephx.Ticket) (epochTicketInstall, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.installs[ticket.ReceiptIdentity()]
	return v, ok
}
func (r *epochTrace) snapshot(client string, cycle int) []epochMgrAttempt {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []epochMgrAttempt
	for _, attempt := range r.attempts {
		if attempt.Client != client || attempt.Cycle != cycle {
			continue
		}
		v := *attempt
		v.Writes = append([]epochAuthWrite(nil), attempt.Writes...)
		if install, ok := r.installs[v.receipt]; ok {
			v.Install = &install
		}
		out = append(out, v)
	}
	return out
}

func epochAttemptMatches(a epochMgrAttempt, expected epochTicketInstall, cycle int, mgrName string, mgrID uint64) bool {
	if a.Install == nil || a.Client != expected.Client || a.Cycle != cycle || expected.Cycle != cycle ||
		*a.Install != expected || expected.Service != ceph.EntityTypeMgr || a.MgrName != mgrName || a.MgrID != mgrID ||
		a.ClientID != expected.ClientID || a.SecretID != expected.SecretID || a.SelectedBlob != expected.BlobLabel ||
		!a.EncodedSame || a.EncodedRounds == 0 || len(a.Writes) != a.EncodedRounds {
		return false
	}
	for i, w := range a.Writes {
		want := transport.AuthRequest
		if i > 0 {
			want = transport.AuthRequestMore
		}
		if w.Tag != uint8(want) || w.Bytes <= 0 || !w.Complete {
			return false
		}
	}
	return true // A complete write chain still says nothing about server acceptance.
}

// These encrypted synthetic replies exercise local provenance, not native
// interoperability or rotating-key generation. Reused SecretID/blob is deliberate.
func epochParsedAuth(t *testing.T, previous *cephx.Client, manager bool) *cephx.Client {
	t.Helper()
	key, encoded := clienttest.CredentialKey(t)
	var c *cephx.Client
	if previous == nil {
		var err error
		c, err = cephx.NewClient("client.provenance", cephx.FromKey(key), 0)
		if err != nil {
			t.Fatal(err)
		}
	} else {
		c = connect.CopyAuth(previous)
	}
	authTicket, err := clienttest.Ticket(cephx.FromKey(key), encoded, ceph.EntityTypeAuth, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	var mgrTicket []byte
	if manager {
		mgrTicket, err = clienttest.Ticket(cephx.FromKey(key), encoded, ceph.EntityTypeMgr, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
	}
	e := wire.Encoder{}
	e.U16(0x100)
	e.U32(0)
	e.Raw(authTicket)
	e.Bytes(nil)
	e.Bytes(mgrTicket)
	if _, _, err := c.Finish(42, e.Data, false); err != nil {
		t.Fatal(err)
	}
	return c
}

func epochTestIssuer(cycle int, sequence uint64, endpoint string) client.AuthIssuerObservation {
	return client.AuthIssuerObservation{Cycle: cycle, Sequence: sequence, Session: &messenger.Session{}, Endpoint: endpoint, MonMap: maps.Mon{Epoch: 10, AuthEpoch: 4}}
}

func TestEpochTraceRetainsExactIssuerForRetainedTicket(t *testing.T) {
	r := newEpochTrace(t)
	r.beginCycle(1)
	hooks := r.hooks("cold")
	first := epochParsedAuth(t, nil, true)
	hooks.Installed(epochTestIssuer(1, 1, "first-monitor:3300"), first)
	original, ok := r.reference(first.Tickets[ceph.EntityTypeMgr])
	if !ok {
		t.Fatal("missing first receipt")
	}
	// Only AUTH is replaced by this response. MGR came from the first MON.
	second := epochParsedAuth(t, first, false)
	hooks.Installed(epochTestIssuer(1, 2, "second-monitor:3300"), second)
	retained, ok := r.reference(second.Tickets[ceph.EntityTypeMgr])
	if !ok || retained != original {
		t.Fatal("retained ticket issuer/install sequence was overwritten")
	}
	for _, snapshot := range []*cephx.Client{connect.CopyAuth(second), connect.InvalidateAuthTickets(second)} {
		if snapshot.Tickets[ceph.EntityTypeMgr].ReceiptIdentity() != first.Tickets[ceph.EntityTypeMgr].ReceiptIdentity() {
			t.Fatal("copy or invalidation changed parse receipt")
		}
	}
	authInstall, ok := r.reference(second.Tickets[ceph.EntityTypeAuth])
	if !ok || authInstall.Sequence != 2 || authInstall.IssuerEndpoint != "second-monitor:3300" {
		t.Fatal("new AUTH parse did not retain its own issuer")
	}
}

func TestEpochTraceRejectsWrongCycleIssuerAndReusedSecretID(t *testing.T) {
	r := newEpochTrace(t)
	r.beginCycle(1)
	hooks := r.hooks("cold")
	old := epochParsedAuth(t, nil, true)
	hooks.Installed(epochTestIssuer(1, 1, "first-monitor:3300"), old)
	r.beginCycle(2)
	current := epochParsedAuth(t, old, true)
	hooks.Installed(epochTestIssuer(2, 2, "second-monitor:3300"), current)
	oldInstall, _ := r.reference(old.Tickets[ceph.EntityTypeMgr])
	expected, _ := r.reference(current.Tickets[ceph.EntityTypeMgr])
	if oldInstall.SecretID != expected.SecretID || oldInstall.BlobLabel != expected.BlobLabel || old.Tickets[ceph.EntityTypeMgr].ReceiptIdentity() == current.Tickets[ceph.EntityTypeMgr].ReceiptIdentity() {
		t.Fatal("reused ID/blob did not retain distinct parse identity")
	}
	underlying, err := current.Authorizer(ceph.EntityTypeMgr)
	if err != nil {
		t.Fatal(err)
	}
	auth, finish := hooks.Manager(2, current, cephmaps.Mgr{Name: "a", GlobalID: 77, Epoch: 8}, ceph.Address{}, policy.ServiceAuth{Authorizer: underlying})
	if _, err := auth.Initial(); err != nil {
		t.Fatal(err)
	}
	auth.(*epochTracedAuth).AuthWriteObserved(transport.AuthRequest, 128, true)
	finish(nil)
	attempt := r.snapshot("cold", 2)[0]
	if !epochAttemptMatches(attempt, expected, 2, "a", 77) {
		t.Fatal("matching provenance rejected")
	}
	if epochAttemptMatches(attempt, oldInstall, 2, "a", 77) {
		t.Fatal("same ID/blob hid wrong cycle and issuer")
	}
	wrongIssuer := expected
	wrongIssuer.IssuerEndpoint = "other-monitor:3300"
	if epochAttemptMatches(attempt, wrongIssuer, 2, "a", 77) {
		t.Fatal("wrong issuer accepted")
	}
	wrongCycle := expected
	wrongCycle.Cycle = 1
	if epochAttemptMatches(attempt, wrongCycle, 2, "a", 77) {
		t.Fatal("wrong cycle accepted")
	}
	if epochAttemptMatches(attempt, expected, 2, "b", 77) || epochAttemptMatches(attempt, expected, 2, "a", 78) {
		t.Fatal("wrong actual manager identity accepted")
	}
}

func TestEpochTraceFreezesSelectionAcrossReplacementAndLateInstallDelivery(t *testing.T) {
	r := newEpochTrace(t)
	r.beginCycle(1)
	hooks := r.hooks("cold")
	selected := epochParsedAuth(t, nil, true)
	underlying, err := selected.Authorizer(ceph.EntityTypeMgr)
	if err != nil {
		t.Fatal(err)
	}
	auth, finish := hooks.Manager(1, selected, cephmaps.Mgr{Name: "a", GlobalID: 77}, ceph.Address{}, policy.ServiceAuth{Authorizer: underlying})
	// Installation callback delivery can race selection. Join by opaque receipt,
	// not callback delivery order or a later cached c.auth pointer.
	hooks.Installed(epochTestIssuer(1, 1, "first-monitor:3300"), selected)
	replacement := epochParsedAuth(t, selected, true)
	hooks.Installed(epochTestIssuer(1, 2, "second-monitor:3300"), replacement)
	if _, err := auth.Initial(); err != nil {
		t.Fatal(err)
	}
	auth.(*epochTracedAuth).AuthWriteObserved(transport.AuthRequest, 128, true)
	finish(context.Canceled)
	expected, _ := r.reference(selected.Tickets[ceph.EntityTypeMgr])
	newer, _ := r.reference(replacement.Tickets[ceph.EntityTypeMgr])
	attempt := r.snapshot("cold", 1)[0]
	if !epochAttemptMatches(attempt, expected, 1, "a", 77) || epochAttemptMatches(attempt, newer, 1, "a", 77) {
		t.Fatal("selected authorizer was attributed to later cached replacement")
	}
	if attempt.HandshakeCompleted || attempt.AuthDoneVerified || attempt.Outcome != "local_context_ended_acceptance_unknown" {
		t.Fatal("canceled wait implied server acceptance")
	}
	// Selected ticket and actual encoded authorizer must agree independently.
	wrong, err := replacement.Authorizer(ceph.EntityTypeMgr)
	if err != nil {
		t.Fatal(err)
	}
	tampered := connect.CopyAuth(replacement)
	ticket := tampered.Tickets[ceph.EntityTypeMgr]
	ticket.Blob = []byte("different-private-ticket")
	tampered.Tickets[ceph.EntityTypeMgr] = ticket
	wrapped, _ := hooks.Manager(1, tampered, cephmaps.Mgr{Name: "a", GlobalID: 77}, ceph.Address{}, policy.ServiceAuth{Authorizer: wrong})
	if _, err := wrapped.Initial(); err != nil {
		t.Fatal(err)
	}
	if r.snapshot("cold", 1)[1].EncodedSame {
		t.Fatal("wrong frozen authorizer Blob matched selected ticket")
	}
}

func TestEpochTraceRedactionAndPartialWriteFacts(t *testing.T) {
	r := newEpochTrace(t)
	r.beginCycle(1)
	hooks := r.hooks("cold")
	client := epochParsedAuth(t, nil, true)
	hooks.Installed(epochTestIssuer(1, 1, "monitor:3300"), client)
	expected, _ := r.reference(client.Tickets[ceph.EntityTypeMgr])
	underlying, err := client.Authorizer(ceph.EntityTypeMgr)
	if err != nil {
		t.Fatal(err)
	}
	auth, finish := hooks.Manager(1, client, cephmaps.Mgr{Name: "a", GlobalID: 77}, ceph.Address{}, policy.ServiceAuth{Authorizer: underlying})
	payload, err := auth.Initial()
	if err != nil {
		t.Fatal(err)
	}
	auth.(*epochTracedAuth).AuthWriteObserved(transport.AuthRequest, 7, false)
	finish(errors.New("never-log-private-transport-error"))
	attempt := r.snapshot("cold", 1)[0]
	if epochAttemptMatches(attempt, expected, 1, "a", 77) || attempt.HandshakeCompleted || attempt.AuthDoneVerified {
		t.Fatal("partial send was reported as accepted/completed")
	}
	data, err := json.Marshal(attempt)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"opaque", "never-log-private-transport-error", string(payload), string(client.Tickets[ceph.EntityTypeMgr].Blob)} {
		if containsEpochSecret(data, secret) {
			t.Fatal("provenance leaked private ticket/authorizer/error")
		}
	}
	secondRun := newEpochTrace(t)
	if r.label("ticket-blob", []byte("opaque")) == secondRun.label("ticket-blob", []byte("opaque")) {
		t.Fatal("labels correlate separate runs")
	}
	attempt.Writes[0].Complete = true
	if r.snapshot("cold", 1)[0].Writes[0].Complete {
		t.Fatal("snapshot aliases recorded write metadata")
	}
}

func TestEpochTraceCallbacksRunAfterPublicationOutsideClientLockAndTolerateClose(t *testing.T) {
	for _, closeDuringCallback := range []bool{false, true} {
		t.Run(fmt.Sprintf("close=%v", closeDuringCallback), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			trace := newEpochTrace(t)
			trace.beginCycle(1)
			hooks := trace.hooks("cold")
			install := hooks.Installed
			var owner atomic.Pointer[control.Client]
			callback := make(chan control.State, 1)
			installed := make(chan struct{}, 1)
			closed := make(chan struct{})
			hooks.Installed = func(info client.AuthIssuerObservation, auth *cephx.Client) {
				c := owner.Load()
				if c != nil {
					// Reentrant Snapshot would deadlock if Client.mu were held.
					callback <- c.Snapshot()
					if closeDuringCallback {
						// Close must be asynchronous because a production callback
						// can run on the supervisor worker Close joins.
						go func() { _ = c.Close(); close(closed) }()
						<-client.Of(c).Ctx.Done()
					}
				}
				install(info, auth)
				if c != nil {
					installed <- struct{}{}
				}
			}
			c, err := control.Dial(context.WithValue(ctx, client.AuthTraceContextKey{}, hooks), controltest.Options(t, 20, [16]byte{1}))
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(c)
			owner.Store(c)
			// Only the supervisor reconnects after bootstrap. A direct
			// connectMonitor call would race its first loop iteration, which
			// can retire this candidate as its own predecessor (GOMAXPROCS=1).
			client.Of(c).Mu.Lock()
			first := client.Of(c).Mon
			client.Of(c).Mu.Unlock()
			first.Fail(errors.New("test: force supervised MON renewal"))
			select {
			case state := <-callback:
				if !state.Monitor.Ready || state.GlobalID == 0 {
					t.Fatal("callback preceded actual ticket publication")
				}
			case <-ctx.Done():
				t.Fatal("install callback blocked while reentering Snapshot")
			}
			select {
			case <-installed:
			case <-ctx.Done():
				t.Fatal("install callback/Close race did not complete")
			}
			if !closeDuringCallback {
				if s, err := client.Of(c).Monitor(ctx); err != nil || s == first {
					t.Fatal("supervised renewal did not publish a fresh MON session", err)
				}
			}
			if closeDuringCallback {
				select {
				case <-closed:
				case <-ctx.Done():
					t.Fatal("asynchronous Close did not complete")
				}
			}
			current := client.Of(c).SnapshotAuth().Tickets[ceph.EntityTypeMgr]
			if proof, ok := trace.reference(current); !ok || proof.Sequence != 2 {
				t.Fatal("published renewed ticket was not attributed to second install")
			}
		})
	}
}

func TestEpochTraceManagerCallbackCanReenterSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	trace := newEpochTrace(t)
	trace.beginCycle(1)
	hooks := trace.hooks("cold")
	manager := hooks.Manager
	var owner atomic.Pointer[control.Client]
	var reentered atomic.Bool
	hooks.Manager = func(cycle int, auth *cephx.Client, target cephmaps.Mgr, address ceph.Address, underlying messenger.Authenticator) (messenger.Authenticator, func(error)) {
		if c := owner.Load(); c != nil {
			state := c.Snapshot()
			if state.Manager.GlobalID != target.GlobalID {
				t.Error("selection used a different manager snapshot")
			}
			reentered.Store(true)
		}
		return manager(cycle, auth, target, address, underlying)
	}
	c, err := control.Dial(context.WithValue(ctx, client.AuthTraceContextKey{}, hooks), controltest.Options(t, 20, [16]byte{1}))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	owner.Store(c)
	if err := c.WaitMgrReady(ctx); err != nil {
		t.Fatal(err)
	}
	if !reentered.Load() {
		t.Fatal("manager selection hook did not run")
	}
	attempts := trace.snapshot("cold", 1)
	expected, ok := trace.reference(client.Of(c).SnapshotAuth().Tickets[ceph.EntityTypeMgr])
	state := c.Snapshot()
	if !ok || len(attempts) != 1 || !epochAttemptMatches(attempts[0], expected, 1, state.Manager.Name, state.Manager.GlobalID) || !attempts[0].AuthDoneVerified || !attempts[0].HandshakeCompleted {
		t.Fatal("synthetic full handshake lost selection/write/acceptance provenance")
	}
}

// Notification joins delayed observer delivery, without another authentication
// exchange, dial, service-key wipe, or sleep. ctx bounds local observation only.
func (r *epochTrace) waitReference(ctx context.Context, ticket cephx.Ticket) (epochTicketInstall, error) {
	receipt := ticket.ReceiptIdentity()
	if receipt == nil {
		return epochTicketInstall{}, errors.New("no parsed-ticket receipt")
	}
	for {
		if err := ctx.Err(); err != nil {
			return epochTicketInstall{}, err
		}
		r.mu.Lock()
		v, ok := r.installs[receipt]
		changed := r.changed
		r.mu.Unlock()
		if ok {
			return v, nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return epochTicketInstall{}, ctx.Err()
		}
	}
}

func TestEpochTraceWaitsForDelayedInstallWithOriginalPublicationCycle(t *testing.T) {
	r := newEpochTrace(t)
	r.beginCycle(1)
	hooks := r.hooks("cold")
	client := epochParsedAuth(t, nil, true)
	// Boundary metadata is captured before callback delivery gets delayed.
	issuer := epochTestIssuer(1, 1, "first-monitor:3300")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	joinedContext := &epochJoinWaitingContext{Context: ctx, waiting: make(chan struct{})}
	result := make(chan epochTicketInstall, 1)
	failed := make(chan error, 1)
	go func() {
		v, err := r.waitReference(joinedContext, client.Tickets[ceph.EntityTypeMgr])
		if err != nil {
			failed <- err
			return
		}
		result <- v
	}()
	select {
	case <-joinedContext.waiting:
	case <-ctx.Done():
		t.Fatal("join did not wait for unpublished observation")
	}
	select {
	case <-result:
		t.Fatal("missing receipt was fabricated before install callback")
	default:
	}
	r.beginCycle(2)
	hooks.Installed(issuer, client)
	select {
	case v := <-result:
		if v.Cycle != 1 || v.Sequence != 1 || v.IssuerEndpoint != "first-monitor:3300" {
			t.Fatal("late delivery used callback's later cycle")
		}
	case err := <-failed:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal("delayed install join did not wake")
	}
	missing := epochParsedAuth(t, client, true)
	canceled, stop := context.WithCancel(context.Background())
	cancelJoin := &epochJoinWaitingContext{Context: canceled, waiting: make(chan struct{})}
	waiting := make(chan error, 1)
	go func() { _, err := r.waitReference(cancelJoin, missing.Tickets[ceph.EntityTypeMgr]); waiting <- err }()
	select {
	case <-cancelJoin.waiting:
	case <-ctx.Done():
		t.Fatal("cancel test did not enter observation wait")
	}
	stop()
	select {
	case err := <-waiting:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("join lost cancellation", err)
		}
	case <-ctx.Done():
		t.Fatal("observation join did not cancel")
	}
}

type epochJoinWaitingContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *epochJoinWaitingContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}
func (r *epochTrace) ticketReferences(auth *cephx.Client) []epochTicketInstall {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []epochTicketInstall
	for _, service := range []uint32{ceph.EntityTypeAuth, ceph.EntityTypeMgr, ceph.EntityTypeOSD} {
		if install, ok := r.installs[auth.Tickets[service].ReceiptIdentity()]; ok {
			out = append(out, install)
		}
	}
	return out
}

func TestEpochTraceKeepsExplicitRefusalSeparateFromCompletedWrite(t *testing.T) {
	r := newEpochTrace(t)
	r.beginCycle(1)
	hooks := r.hooks("cold")
	client := epochParsedAuth(t, nil, true)
	hooks.Installed(epochTestIssuer(1, 1, "monitor:3300"), client)
	underlying, err := client.Authorizer(ceph.EntityTypeMgr)
	if err != nil {
		t.Fatal(err)
	}
	auth, finish := hooks.Manager(1, client, cephmaps.Mgr{Name: "a", GlobalID: 77}, ceph.Address{}, policy.ServiceAuth{Authorizer: underlying})
	if _, err := auth.Initial(); err != nil {
		t.Fatal(err)
	}
	auth.(*epochTracedAuth).AuthWriteObserved(transport.AuthRequest, 128, true)
	finish(&ceph.AuthenticationError{Method: 2, Code: -13})
	attempt := r.snapshot("cold", 1)[0]
	var soak authEpochSoakRecord
	attempts := []epochMgrAttempt{attempt, {Outcome: "authenticated_handshake_complete", HandshakeCompleted: true}}
	soak.recordFirstMgr(attempts)
	request := freezeEpochAuthFailure(t, 1, attempt.finishedAt.Add(time.Minute), control.State{}, control.State{}, attempts, nil, context.DeadlineExceeded)
	if attempt.finishedAt.IsZero() || !request.Rejection.At.Equal(attempt.finishedAt) || request.Rejection.Error != attempt.Outcome || soak.FirstMgrAttempts != 2 || soak.FirstMgrOutcome != attempt.Outcome || soak.FirstMgrCode != -13 || soak.FirstMgr != "refused_or_failed" {
		t.Fatal("retry overwrote first refusal")
	}
	if !attempt.Writes[0].Complete || attempt.AuthDoneVerified || attempt.HandshakeCompleted || attempt.Outcome != "explicit_authentication_refusal" || attempt.RefusalMethod != 2 || attempt.RefusalCode != -13 {
		t.Fatal("server refusal was hidden or confused with successful local write")
	}
}
