package integration_test

import (
	"testing"
)

func TestListenerWorkerStacks(t *testing.T) {
	const receiver = "github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore.(*Stateless[...])."
	for _, tc := range []struct {
		stack string
		want  int
	}{
		{receiver + "serve(0x1)", 1},
		{"net.(*TCPConn).Read(...)\n" + receiver + "handshake(0x1)\n" + receiver + "serve(0x1)", 1},
		{receiver + "finishLocked.func1()", 1},
		{receiver + "renamedWorker()", 1},
		{"other.Accept(...)\ncreated by " + receiver + "finishLocked in goroutine 2", 0},
		{receiver + "serve(...)\n\n" + receiver + "handshake(...)", 2},
	} {
		if got := countListenerWorkers(tc.stack); got != tc.want {
			t.Errorf("countListenerWorkers(%q) = %d, want %d", tc.stack, got, tc.want)
		}
	}
}
