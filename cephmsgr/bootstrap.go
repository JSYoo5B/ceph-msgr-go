package cephmsgr

import (
	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
)

func retryableSetup(err error) bool {
	return session.RetryableSetupError(err)
}
