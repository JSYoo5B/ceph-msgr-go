package cleanuptest

import (
	"runtime"
	"strings"
	"testing"
	"time"
)

// Workers records the live goroutines with a module frame. Keep only their
// identifiers, so a departing old worker cannot mask a new one left behind.
func Workers() map[string]bool {
	buf := make([]byte, 64<<10)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return moduleWorkers(string(buf[:n]))
		}
		buf = make([]byte, len(buf)*2)
	}
}

func moduleWorkers(stacks string) map[string]bool {
	ids := make(map[string]bool)
	for _, stack := range strings.Split(stacks, "\n\n") {
		header, frames, ok := strings.Cut(stack, "\n")
		if !ok {
			continue
		}
		frames, _, _ = strings.Cut(frames, "\ncreated by ")
		if strings.Contains("\n"+frames, "\ngithub.com/JSYoo5B/ceph-msgr-go/") {
			id, _, _ := strings.Cut(strings.TrimPrefix(header, "goroutine "), " ")
			ids[id] = true
		}
	}
	return ids
}

// CheckWorkers waits for all module workers started since before to leave.
// Call it on the same test goroutine that took the snapshot.
func CheckWorkers(t testing.TB, before map[string]bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		after := Workers()
		for id := range before {
			delete(after, id)
		}
		if len(after) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("%d new module goroutines remain after Close", len(after))
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}
