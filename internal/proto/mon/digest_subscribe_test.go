package mon

import (
	"bytes"
	"testing"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"

	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
)

func TestDigestSubscriptionIndependentVector(t *testing.T) {
	want := prototest.Hex(t, `
03000000
09000000 6d6772646967657374 0000000000000000 00
06000000 6d67726d6170 0000000000000000 00
06000000 6d6f6e6d6170 0000000000000000 00
00000000
`)
	msg := mustSubscribe(t, "", ControlItems(cephmon.SubscribeItem{What: "mgrdigest", Start: 0})...)
	if msg.Type != 15 || msg.Version != 3 || msg.CompatVersion != 1 || msg.Priority != 127 || msg.Transaction != 0 || !bytes.Equal(msg.Front, want) || len(msg.Middle) != 0 || len(msg.Data) != 0 {
		t.Fatal("digest subscription changed its continuous start, maps or empty hostname")
	}
}
