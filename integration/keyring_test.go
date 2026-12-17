package integration_test

import (
	"context"
	"encoding/json"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// TestCephKeyringIntegration checks the selected identity against independent
// native credential output for the fixture keyring.
//
//scenario:covers Messenger/CephX
//fixture:shareable authenticates fixture identities from a keyring and runs reads only
func TestCephKeyringIntegration(t *testing.T) {
	controlDir := ordinaryLogFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	data, err := os.ReadFile(filepath.Join(controlDir, "clients.keyring"))
	if err != nil {
		t.Fatal("read native multi-identity keyring", err)
	}
	type credential struct {
		identity string
		key      ceph.Key
	}
	var credentials []credential
	for _, test := range []struct{ identity, oracle string }{{"client.test", "key"}, {"client.readonly", "readonly.key"}} {
		key, err := parseTestKeyring(data, test.identity)
		if err != nil {
			t.Fatal("select native keyring identity", test.identity, err)
		}
		encoded, err := os.ReadFile(filepath.Join(controlDir, test.oracle))
		if err != nil {
			t.Fatal("read independent ceph-authtool key oracle", err)
		}
		oracle, err := ceph.ParseKey(strings.TrimSpace(string(encoded)))
		if err != nil || !reflect.DeepEqual(key, oracle) {
			t.Fatal("keyring selection differs from native --print-key", test.identity, err)
		}
		credentials = append(credentials, credential{identity: test.identity, key: key})
	}
	if _, err := parseTestKeyring(data, "client.absent"); err == nil {
		t.Fatal("absent identity selected another entity")
	}
	clear(data) // Returned keys must remain usable independently of the input.
	var previousID uint64
	for _, credential := range credentials {
		options := integrationOptions(t)
		options.Identity, options.Key = credential.identity, credential.key
		client, err := control.Dial(ctx, options)
		if err != nil {
			t.Fatal("authenticate from native text keyring", credential.identity, err)
		}
		func() {
			defer cleanuptest.Close(client)
			state := client.Snapshot()
			if state.GlobalID == 0 || state.GlobalID == previousID || state.FSID.String() != options.ExpectedFSID {
				t.Fatal("keyring identity did not establish a distinct admitted client", state)
			}
			previousID = state.GlobalID
			command, err := newCommand("status", map[string]any{"format": "json"})
			if err != nil {
				t.Fatal(err)
			}
			result, err := client.MonCommand(ctx, command)
			var status struct {
				FSID string `json:"fsid"`
			}
			if err != nil || json.Unmarshal(result.Data, &status) != nil || status.FSID != state.FSID.String() {
				t.Fatal("MON read using selected keyring credential", credential.identity, err)
			}
			command, err = newCommand("iostat", map[string]any{"width": 80, "print_header": false})
			if err != nil {
				t.Fatal(err)
			}
			if result, err := client.MgrCommand(ctx, command); err != nil || len(result.Data) == 0 {
				t.Fatal("MGR read using selected keyring credential", credential.identity, err)
			}
			t.Logf("%s: native text keyring matches --print-key and authenticates MON/MGR", credential.identity)
		}()
	}
}
