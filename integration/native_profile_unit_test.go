package integration_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestPollAgainAllowsOneFinalObservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		deadline := time.Now().Add(time.Second)
		if pollAgainContext(ctx, deadline, time.Minute) {
			t.Fatal("retried after cancellation")
		}
		during, stop := context.WithCancel(t.Context())
		defer stop()
		time.AfterFunc(time.Millisecond, stop)
		if pollAgainContext(during, deadline, time.Minute) || during.Err() != context.Canceled || !time.Now().Before(deadline) {
			t.Fatal("did not stop during a cancelled pause")
		}
		if !pollAgain(deadline, time.Minute) || !time.Now().Equal(deadline) {
			t.Fatal("expected a final observation at the deadline")
		}
		if pollAgain(deadline, time.Minute) {
			t.Fatal("continued polling after the final observation")
		}
	})
}
