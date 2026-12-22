package messenger

import (
	"context"
	"errors"
	"net"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// noDial and noAuthenticator complete a dialing policy whose test drives
// the accepting decisions alone.
func noDial(context.Context, ceph.Address) (net.Conn, error) {
	return nil, errors.New("synthetic endpoint does not dial")
}

func noAuthenticator() (Authenticator, error) {
	return nil, errors.New("synthetic endpoint does not authenticate")
}
