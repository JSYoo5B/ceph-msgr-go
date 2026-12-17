package controltest

import (
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

// Options returns the options of a client.test client whose MON and other
// peers are the synthetic peers of clienttest.Dialer for release and fsid.
func Options(t testing.TB, release byte, fsid [16]byte) control.Options {
	t.Helper()
	key, _ := clienttest.CredentialKey(t)
	return control.Options{Monitors: []string{"192.0.2.1:3300"}, Identity: "client.test", Key: key, ConnectTimeout: time.Second, DialContext: clienttest.Dialer(t, release, fsid)}
}

// Dial dials a client with options, fails t when Dial fails and closes the
// client when t ends.
func Dial(t testing.TB, ctx context.Context, options control.Options) *control.Client {
	t.Helper()
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}
