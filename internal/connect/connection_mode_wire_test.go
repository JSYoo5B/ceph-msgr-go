package connect_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestConnectionModeDefaultAndWireSelection(t *testing.T) {
	if connect.Mode(0) != messenger.SecureMode || connect.Mode(messenger.SecureMode) != messenger.SecureMode || connect.Mode(messenger.CRCMode) != messenger.CRCMode {
		t.Fatal("connection mode defaults or wire selections changed")
	}
}
