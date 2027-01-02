package integration_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestFSMapMDSReadsOneDaemonOfTheFilesystem: the MDS is taken from its
// filesystem's info by name and GID key; another filesystem's daemon of the
// same name, a missing daemon and a key that does not match the GID are not.
func TestFSMapMDSReadsOneDaemonOfTheFilesystem(t *testing.T) {
	dump := func(fscid int64, key string, gid uint64, name string) string {
		return fmt.Sprintf(`{"id":%d,"mdsmap":{"info":{%q:{"gid":%d,"name":%q,"state":"up:active","addrs":{"addrvec":[{"type":"v2","addr":"10.0.0.5:6800","nonce":77},{"type":"v1","addr":"10.0.0.5:6801","nonce":77}]}}}}}`, fscid, key, gid, name)
	}
	raw := `{"epoch":9,"filesystems":[` + dump(1, "gid_100", 100, "x") + `,` + dump(2, "gid_4321", 4321, "a") + `]}`
	epoch, info, err := fsMapMDS([]byte(raw), 2, "a")
	if err != nil || epoch != 9 || info.GID != 4321 || info.State != "up:active" || len(info.Addrs.Addrvec) != 2 || info.Addrs.Addrvec[0] != (nativeMgrAddress{Type: "v2", Addr: "10.0.0.5:6800", Nonce: 77}) {
		t.Fatal("MDS of filesystem 2:", epoch, info, err)
	}
	for name, c := range map[string]struct {
		raw   string
		fscid int64
		mds   string
	}{
		"other filesystem": {raw, 1, "a"},
		"missing daemon":   {raw, 2, "b"},
		"key mismatch":     {`{"epoch":9,"filesystems":[` + dump(2, "gid_1", 4321, "a") + `]}`, 2, "a"},
		"malformed":        {`{"filesystems":`, 2, "a"},
	} {
		if _, _, err := fsMapMDS([]byte(c.raw), c.fscid, c.mds); err == nil {
			t.Error(name, "accepted")
		}
	}
}

// TestFreshPairAcceptsTheMDSIdentification: the MDS's MGR client is lossy
// without a cookie, like the OSD's; a CLIENT_IDENT that is not lossy or
// carries a cookie is not the predicted MDS identification, and the error
// names the MDS.
func TestFreshPairAcceptsTheMDSIdentification(t *testing.T) {
	since := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	mds, mgr := pairLogs(nil, nil, true)
	mds.Daemon = "mds.a"
	if _, err := freshPair(mds, mgr, since, 4167, mdsPairSpec("a")); err != nil {
		t.Error("lossy MDS session rejected:", err)
	}
	for name, change := range map[string]func(*handshakeLog, *handshakeLog){
		"cookie":       func(c, m *handshakeLog) { c.Events[0].Cookie, m.Events[0].Cookie = "k1", "k1" },
		"not lossy":    func(c, m *handshakeLog) { c.Events[0].Flags, m.Events[0].Flags = "0", "0" },
		"no MMgrOpen":  func(c, _ *handshakeLog) { c.Events = slices.Delete(c.Events, 3, 4) },
		"other gid":    func(c, _ *handshakeLog) { c.Events[1].GID = "1" },
		"stateful ack": func(c, _ *handshakeLog) { c.Events[2].Lossy = "0" },
	} {
		mds, mgr := pairLogs(nil, nil, true)
		change(&mds, &mgr)
		_, err := freshPair(mds, mgr, since, 4167, mdsPairSpec("a"))
		if err == nil {
			t.Error(name, "accepted as the MDS's fresh session")
		} else if !strings.Contains(err.Error(), "mds.a") {
			t.Error(name, "error does not name the MDS:", err)
		}
	}
}
