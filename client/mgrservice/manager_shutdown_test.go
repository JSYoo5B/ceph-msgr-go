package mgrservice

import (
	"testing"
	"testing/synctest"
)

func TestCloseWaitsForServiceHandshakeCleanup(t *testing.T) {
	synctest.Test(t, serviceSetup().CheckShutdown)
}
