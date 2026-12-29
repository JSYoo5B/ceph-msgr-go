package integration_test

import (
	"bytes"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"regexp"
	"testing"
)

// librados of Reef logs these lines before it uses the key it is given.
var rbdKeyringSearch = regexp.MustCompile(`(?m)^\S+ [0-9a-f]+ -1 (auth: unable to find a keyring on |AuthRegistry\(0x[0-9a-f]+\) no keyring found at ).*\n?`)

// rbdNativeErrors is what a native RBD tool logged at error level.
func rbdNativeErrors(stderr []byte) []byte {
	if !testcluster.RunsCeph(19) {
		stderr = rbdKeyringSearch.ReplaceAll(stderr, nil)
	}
	return bytes.TrimSpace(stderr)
}

func TestRBDNativeErrorsKeepsEveryOtherLine(t *testing.T) {
	search := "2026-12-29T01:27:25.996+0000 7f79b8b36740 -1 auth: unable to find a keyring on /etc/ceph/ceph.client.a.keyring: (2) No such file or directory\n" +
		"2026-12-29T01:27:25.996+0000 7f79b8b36740 -1 AuthRegistry(0x5633) no keyring found at /etc/ceph/ceph.client.a.keyring, disabling cephx\n"
	failure := "2026-12-29T01:27:26.000+0000 7f79b8b36740 -1 librbd::Journal: failed to append"
	if got := rbdNativeErrors([]byte(search)); len(got) != 0 {
		t.Fatalf("the search for a keyring is an error: %q", got)
	}
	if got := rbdNativeErrors([]byte(search + failure + "\n")); string(got) != failure {
		t.Fatalf("another error is lost: %q", got)
	}
}
