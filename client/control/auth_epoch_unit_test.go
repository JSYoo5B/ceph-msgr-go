package control_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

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
	finish(&ceph.AuthenticationError{Method: 2, Code: -cephEACCES})
	attempt := r.snapshot("cold", 1)[0]
	var soak authEpochSoakRecord
	attempts := []epochMgrAttempt{attempt, {Outcome: "authenticated_handshake_complete", HandshakeCompleted: true}}
	soak.recordFirstMgr(attempts)
	request := freezeEpochAuthFailure(t, 1, attempt.finishedAt.Add(time.Minute), control.State{}, control.State{}, attempts, nil, context.DeadlineExceeded)
	if attempt.finishedAt.IsZero() || !request.Rejection.At.Equal(attempt.finishedAt) || request.Rejection.Error != attempt.Outcome || soak.FirstMgrAttempts != 2 || soak.FirstMgrOutcome != attempt.Outcome || soak.FirstMgrCode != -cephEACCES || soak.FirstMgr != "refused_or_failed" {
		t.Fatal("retry overwrote first refusal")
	}
	if !attempt.Writes[0].Complete || attempt.AuthDoneVerified || attempt.HandshakeCompleted || attempt.Outcome != "explicit_authentication_refusal" || attempt.RefusalMethod != 2 || attempt.RefusalCode != -cephEACCES {
		t.Fatal("server refusal was hidden or confused with successful local write")
	}
}
