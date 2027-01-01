package control_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// epochAuthBundleRequest is the cold client's frozen record of its first
// rejected MGR authentication in the fixture's collect-auth-bundle schema. Ticket
// labels are the trace's opaque
// run-scoped HMACs; no key, ticket or proof is included.
type epochAuthBundleRequest struct {
	Label      string `json:"label"`
	Provenance struct {
		Producer string `json:"producer"`
		Subject  string `json:"subject"`
		Run      string `json:"run"`
	} `json:"provenance"`
	Expected struct {
		FSID     string   `json:"fsid"`
		Monitors []string `json:"monitors"`
		Manager  string   `json:"manager"`
		GID      uint64   `json:"gid"`
	} `json:"expected_target"`
	Rejection struct {
		Run         string    `json:"run"`
		Cycle       int       `json:"cycle"`
		Attempt     int       `json:"attempt"`
		At          time.Time `json:"at"`
		Target      string    `json:"target"`
		TargetGID   uint64    `json:"target_gid"`
		ClientID    uint64    `json:"client_id,omitempty"`
		SecretID    *uint64   `json:"secret_id,omitempty"`
		TicketLabel string    `json:"ticket_label,omitempty"`
		Result      int       `json:"result"`
		Error       string    `json:"error"`
	} `json:"first_failure"`
	Held *struct {
		ClientID uint64 `json:"client_id"`
		Usable   bool   `json:"usable"`
	} `json:"held_session,omitempty"`
	Tickets []epochAuthBundleTicket `json:"consumer_tickets,omitempty"`
}

type epochAuthBundleTicket struct {
	Run             string `json:"run"`
	Cycle           int    `json:"cycle"`
	Service         int    `json:"service"`
	SecretID        uint64 `json:"secret_id"`
	Label           string `json:"label"`
	IssuerMonmap    uint64 `json:"issuer_monmap_epoch,omitempty"`
	IssuerAuthEpoch uint64 `json:"issuer_auth_epoch,omitempty"`
}

// freezeEpochAuthFailure records the first cold MGR rejection of cycle with
// the identities the clients saw, before any diagnostic runs.
func freezeEpochAuthFailure(t *testing.T, cycle int, at time.Time, cold, held control.State, attempts []epochMgrAttempt, installs []epochTicketInstall, err error) epochAuthBundleRequest {
	var request epochAuthBundleRequest
	request.Label = "auth-epoch"
	request.Provenance.Producer = "ceph-msgr-go integration/fixture"
	request.Provenance.Subject = "ceph-msgr-go cephmsgr cold client"
	request.Provenance.Run = t.Name()
	request.Expected.FSID = cold.FSID.String()
	for _, member := range cold.Monitor.Members {
		request.Expected.Monitors = append(request.Expected.Monitors, member.Name)
	}
	slices.Sort(request.Expected.Monitors)
	request.Expected.Manager, request.Expected.GID = cold.Manager.Name, cold.Manager.GlobalID
	rejection := &request.Rejection
	rejection.Run, rejection.Cycle, rejection.At, rejection.ClientID, rejection.Error = t.Name(), cycle, at.UTC(), cold.GlobalID, fmt.Sprint(err)
	if len(attempts) > 0 {
		first := attempts[0]
		if !first.finishedAt.IsZero() && !first.HandshakeCompleted {
			rejection.At, rejection.Error = first.finishedAt, first.Outcome
		}
		request.Expected.Manager, request.Expected.GID = first.MgrName, first.MgrID
		secretID := first.SecretID
		rejection.Attempt, rejection.ClientID, rejection.SecretID, rejection.TicketLabel, rejection.Result = int(first.Attempt), first.ClientID, &secretID, first.SelectedBlob, int(first.RefusalCode)
	}
	if request.Expected.Manager != "" {
		rejection.Target = "mgr." + request.Expected.Manager
	}
	rejection.TargetGID = request.Expected.GID
	request.Held = &struct {
		ClientID uint64 `json:"client_id"`
		Usable   bool   `json:"usable"`
	}{held.GlobalID, held.Manager.Ready}
	for _, install := range installs {
		request.Tickets = append(request.Tickets, epochAuthBundleTicket{Run: t.Name(), Cycle: install.Cycle, Service: int(install.Service), SecretID: install.SecretID,
			Label: install.BlobLabel, IssuerMonmap: uint64(install.MonEpoch), IssuerAuthEpoch: uint64(install.AuthEpoch)})
	}
	return request
}

// collectEpochAuthBundle asks the fixture for the bounded first-failure
// bundle and logs it. It never changes the test's outcome: a bundle that
// cannot be collected is logged as unavailable before the caller reports the
// original rejection. The fixture never repeats the authentication or the
// wipe, raises no debug level, and reports generation equality as
// unavailable/unverified.
func collectEpochAuthBundle(t *testing.T, request epochAuthBundleRequest) {
	t.Helper()
	control := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	input, err := json.Marshal(request)
	if control == "" || err != nil {
		t.Logf("AUTH_FIRST_FAILURE_BUNDLE unavailable: control=%t encode=%v", control != "", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	if err := testcluster.RequestControl(ctx, control, "collect-auth-bundle", "auth-bundle-collect", base64.RawURLEncoding.EncodeToString(input)); err != nil {
		t.Logf("AUTH_FIRST_FAILURE_BUNDLE unavailable: %v", err)
		return
	}
	var data json.RawMessage
	err = readNativeReceiptFile(filepath.Join(control, "auth-first-failure-bundle.json"), 1<<20, errors.New("auth receipt exceeds size limit"), &data)
	var receipt struct {
		Label     string `json:"label"`
		Rejection struct {
			At time.Time `json:"at"`
		} `json:"first_failure"`
		GenerationEquality string          `json:"generation_equality"`
		Verdict            json.RawMessage `json:"verdict"`
	}
	if err != nil || json.Unmarshal(data, &receipt) != nil || receipt.Label != request.Label || !receipt.Rejection.At.Equal(request.Rejection.At) {
		t.Logf("AUTH_FIRST_FAILURE_BUNDLE unavailable: receipt %v", err)
		return
	}
	t.Logf("AUTH_FIRST_FAILURE_BUNDLE generation_equality=%s verdict=%s", receipt.GenerationEquality, receipt.Verdict)
	t.Logf("AUTH_FIRST_FAILURE_BUNDLE %s", data)
}
