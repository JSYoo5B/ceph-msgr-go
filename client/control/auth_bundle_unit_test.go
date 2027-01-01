package control_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
)

func TestFreezeEpochAuthFailureCarriesNoSecrets(t *testing.T) {
	attempt := epochMgrAttempt{receipt: "never-log-receipt", Client: "cold", Cycle: 1, Attempt: 1, ClientID: 42, SecretID: 3, SelectedBlob: "hmac-label",
		MgrName: "a", MgrID: 4161, RefusalCode: -cephEACCES, Install: &epochTicketInstall{Service: 16}}
	cold := control.State{FSID: ceph.FSID{0xf5}, GlobalID: 42, Monitor: control.MonitorState{Members: []control.MonitorMember{{Name: "b"}, {Name: "a"}, {Name: "c"}}}, Manager: control.ManagerState{Name: "b", GlobalID: 4170}}
	held := control.State{GlobalID: 41, Manager: control.ManagerState{Ready: true}}
	request := freezeEpochAuthFailure(t, 1, time.Unix(100, 0), cold, held, []epochMgrAttempt{attempt},
		[]epochTicketInstall{{Cycle: 1, Service: 16, SecretID: 3, BlobLabel: "hmac-label", MonEpoch: 5, AuthEpoch: 3}}, errors.New("authentication rejected"))
	data, err := json.Marshal(request)
	// The selected attempt, not the client's later MgrMap view, names the target.
	if err != nil || request.Rejection.Target != "mgr.a" || request.Expected.GID != 4161 || request.Rejection.Result != -cephEACCES || *request.Rejection.SecretID != 3 ||
		!slices.Equal(request.Expected.Monitors, []string{"a", "b", "c"}) || len(request.Tickets) != 1 || request.Held == nil || !request.Held.Usable {
		t.Fatal("frozen request", string(data), err)
	}
	const fixture = "../../integration/fixture/testdata/auth-epoch-request.json"
	want, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, bytes.TrimSpace(want)) {
		t.Fatal("request differs from the fixture decoder test input")
	}
	if bytes.Contains(data, []byte("never-log-receipt")) {
		t.Fatal("request carries the private attempt receipt")
	}
}
