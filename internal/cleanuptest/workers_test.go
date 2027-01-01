package cleanuptest

import "testing"

func TestWorkersMatchFramesOnceAndIgnoreCreators(t *testing.T) {
	const frame = "github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore.worker()"
	stacks := "goroutine 1 [running]:\n" + frame + "\n" + frame + "\n\ngoroutine 2 [waiting]:\nother.func()\ncreated by " + frame + "\n\ngoroutine 3 [waiting]:\nother.func()\n" + frame
	ids := moduleWorkers(stacks)
	if !ids["1"] || !ids["3"] || len(ids) != 2 {
		t.Fatal(ids)
	}
}
