package cephmsgr

import (
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func retryableSetup(err error) bool {
	return messenger.RetryableSetupError(err)
}
