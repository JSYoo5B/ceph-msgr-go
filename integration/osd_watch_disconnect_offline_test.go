package integration_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
)

func TestWatchDisconnectObservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, delay := range []time.Duration{5 * time.Second, 3 * time.Second} {
			next := func(context.Context) (osd.WatchEvent, error) {
				time.Sleep(delay)
				return osd.WatchEvent{Cookie: 7}, nil
			}
			verified := false
			event, elapsed, err := observeWatchDisconnect(t.Context(), next, func() error {
				time.Sleep(4*time.Second + time.Millisecond)
				verified = true
				return nil
			})
			if !verified || err != nil || event.Cookie != 7 || elapsed != delay {
				t.Fatalf("disconnect after %s with delayed list: verified=%t event=%+v elapsed=%s err=%v", delay, verified, event, elapsed, err)
			}
		}
		failure := errors.New("registration missing")
		_, _, err := observeWatchDisconnect(t.Context(), func(ctx context.Context) (osd.WatchEvent, error) {
			<-ctx.Done()
			return osd.WatchEvent{}, ctx.Err()
		}, func() error { return failure })
		if !errors.Is(err, failure) {
			t.Fatal("lost registration failure", err)
		}
	})
}
