package controltest

import (
	"os"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// NativeOptions returns the options of a client of the cluster the native
// integration tests name (CEPH_MSGR_MONITORS, CEPH_MSGR_KEY_FILE,
// CEPH_MSGR_IDENTITY, CEPH_MSGR_FSID and CEPH_MSGR_TEST_CONNECTION_MODE) and
// skips t when no cluster is named. The tests that use it are opt-in and use
// actual daemon responses as the oracle; no Ceph executable is invoked by the
// client or by the Go test.
func NativeOptions(t *testing.T) control.Options {
	t.Helper()
	monitors := os.Getenv("CEPH_MSGR_MONITORS")
	if monitors == "" {
		t.Skip("set CEPH_MSGR_MONITORS, CEPH_MSGR_KEY_FILE and CEPH_MSGR_IDENTITY for a real cluster")
	}
	encoded, err := os.ReadFile(os.Getenv("CEPH_MSGR_KEY_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	key, err := ceph.ParseKey(strings.TrimSpace(string(encoded)))
	if err != nil {
		t.Fatal(err)
	}
	mode := messenger.SecureMode
	switch os.Getenv("CEPH_MSGR_TEST_CONNECTION_MODE") {
	case "", "secure":
	case "crc":
		if os.Getenv("CEPH_MSGR_TEST_MODE_REJECTION") != "" {
			t.Fatal("CRC mode cannot use the secure-client mode-rejection fixture")
		}
		mode = messenger.CRCMode
	default:
		t.Fatal("CEPH_MSGR_TEST_CONNECTION_MODE must be secure or crc")
	}
	var pin ceph.FSID
	if raw := os.Getenv("CEPH_MSGR_FSID"); raw != "" {
		var parseErr error
		pin, parseErr = ceph.ParseFSID(raw)
		if parseErr != nil {
			t.Fatal(parseErr)
		}
	}
	return control.Options{Monitors: strings.Split(monitors, ","), Identity: os.Getenv("CEPH_MSGR_IDENTITY"), Key: key, ExpectedFSID: pin, DialContext: testcluster.Dialer(), ConnectionMode: mode}
}
