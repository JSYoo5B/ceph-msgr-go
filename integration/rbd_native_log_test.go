package integration_test

import (
	"regexp"
	"testing"
)

// rbdKeyringSearch matches the two lines that librados of Quincy and Reef logs at error level
// when it looks for a keyring file, although the caller then sets the key
// (v17.2.8 and v18.2.7 src/auth/KeyRing.cc and src/auth/AuthRegistry.cc). Squid and later return
// this error to the caller and log nothing.
var rbdKeyringSearch = regexp.MustCompile(`(?m)^\S+ [0-9a-f]+ -1 (?:` +
	`auth: unable to find a keyring on /etc/ceph/\S+: \(2\) No such file or directory|` +
	`AuthRegistry\(0x[0-9a-f]+\) no keyring found at /etc/ceph/\S+, disabling cephx)(?:\n|\z)`)

// rbdNativeErrors is what a native RBD program wrote to stderr on this Ceph
// release, without the search for a keyring on Quincy and Reef.
func rbdNativeErrors(release uint8, stderr []byte) []byte {
	if release >= 19 {
		return stderr
	}
	return rbdKeyringSearch.ReplaceAll(stderr, nil)
}

func TestRBDNativeErrorsKeepsEveryOtherLine(t *testing.T) {
	const (
		head    = "2026-12-29T01:27:25.996+0000 7f79b8b36740 -1 "
		paths   = "/etc/ceph/ceph.client.a.keyring,/etc/ceph/ceph.keyring,/etc/ceph/keyring,/etc/ceph/keyring.bin"
		file    = head + "auth: unable to find a keyring on " + paths + ": (2) No such file or directory\n"
		cephx   = head + "AuthRegistry(0x5633d0a1b2c8) no keyring found at " + paths + ", disabling cephx\n"
		failure = head + "librbd::Journal: failed to append\n"
	)
	for _, release := range []uint8{17, 18} {
		if got := rbdNativeErrors(release, []byte(file+cephx+file+cephx)); len(got) != 0 {
			t.Fatalf("the search for a keyring is an error on Ceph %d: %q", release, got)
		}
	}
	if got := rbdNativeErrors(18, []byte(file+failure+cephx)); string(got) != failure {
		t.Fatalf("another error is lost: %q", got)
	}
	for _, line := range []string{
		failure,
		"\n",
		head + "auth: unable to find a keyring on " + paths + ": (13) Permission denied\n",
		head + "auth: failed to load /etc/ceph/ceph.keyring: (5) Input/output error\n",
		head + "AuthRegistry(0x5633d0a1b2c8) no keyring found at " + paths + ", disabling cephx and more\n",
		"Traceback: " + file,
	} {
		if got := rbdNativeErrors(18, []byte(line)); string(got) != line {
			t.Errorf("%q is accepted on Reef, left %q", line, got)
		}
	}
	for _, release := range []uint8{19, 20, 21} {
		if got := rbdNativeErrors(release, []byte(file+cephx)); string(got) != file+cephx {
			t.Errorf("Ceph %d may search for a keyring: %q", release, got)
		}
	}
}
