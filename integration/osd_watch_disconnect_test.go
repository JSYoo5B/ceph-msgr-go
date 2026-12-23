package integration_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
)

// The OSD ends a registration with a DISCONNECT event while the watcher's
// connection is still up in two cases (PrimaryLogPG handle_watch_timeout and
// _delete_oid): the watcher stopped pinging past its timeout, or another
// client deleted the object. The handle delivers that event and then reports
// osd.ErrWatchDisconnected; nothing is re-registered automatically.
//
//scenario:covers CLIENT to OSD
//fixture:shareable watches owned UUID objects and deletes them; checked cleanup removes the remaining owned objects
func TestCephOSDWatchDisconnectIntegration(t *testing.T) {
	modern := isReplicatedPGFixtureProfile()
	var c *control.Client
	var base osdFixtureOracle
	if modern {
		c, _, base, _ = replicatedPGFixture(t)
	} else {
		c, _, base, _ = osdFixture(t)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	owned := func(call context.Context, mode string, input omapWriteInput) omapWriteReceipt {
		if modern {
			return replicatedPGOwned(t, call, base, mode, input)
		}
		return nativeOmapWrite(t, call, base, mode, input)
	}
	place := func(name string) osdFixtureOracle {
		if modern {
			return replicatedPGNative(t, ctx, name).Placement
		}
		return nativeMutation(t, ctx, map[string]any{"compare": false, "placement": true, "object": name, "namespace": ""}).Placement
	}
	requestFor := func(route osdFixtureOracle, ops ...osd.Operation) osd.Request {
		if modern {
			return replicatedPGRequest(route, ops...)
		}
		return osdObjectRequest(route, ops...)
	}
	prepared := false
	t.Cleanup(func() {
		if !prepared {
			return
		}
		cleanup, stop := context.WithTimeout(context.Background(), 60*time.Second)
		defer stop()
		if result := owned(cleanup, "cleanup", omapWriteInput{}); !result.Cleanup.Removed {
			t.Error("owned watch objects were not removed", result.Cleanup)
		}
	})
	seeded := owned(ctx, "prepare", omapWriteInput{Seed: &omapWriteSeed{Baseline: []byte("watched")}, Reserve: 1})
	prepared = true
	if len(seeded.Objects) != 2 {
		t.Fatal("owned watch objects differ", seeded.Objects)
	}
	globalID := c.Snapshot().GlobalID
	expectDisconnect := func(t *testing.T, w *osd.Watch, within time.Duration, verify func() error) time.Duration {
		t.Helper()
		wait, stop := context.WithTimeout(ctx, within)
		defer stop()
		event, elapsed, err := observeWatchDisconnect(wait, w.Next, verify)
		if err != nil || event.Opcode != cephosd.WatchEventDisconnect || event.Cookie != w.Cookie() || event.GlobalID != globalID {
			t.Fatalf("expected a DISCONNECT event for cookie %d: %+v %v", w.Cookie(), event, err)
		}
		if _, err := w.Next(ctx); !errors.Is(err, osd.ErrWatchDisconnected) {
			t.Fatal("the handle did not end after DISCONNECT", err)
		}
		return elapsed
	}

	t.Run("timeout without pings", func(t *testing.T) {
		name := seeded.Objects[0]
		route := place(name)
		o, err := osd.Open(ctx, c, osd.Target{ID: route.ID, Address: route.Address})
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(o)
		const timeout = 5
		w, _, err := o.WatchObject(ctx, requestFor(route), osd.WatchOptions{TimeoutSeconds: timeout})
		if err != nil {
			t.Fatal("watch", err)
		}
		defer cleanuptest.Close(w)
		// No Ping is sent. Start observing immediately after registration.
		elapsed := expectDisconnect(t, w, 60*time.Second, func() error {
			listed, err := watchReconnectList(ctx, name)
			if err != nil || len(listed.Entries) != 1 || listed.Entries[0].GlobalID != globalID || listed.Entries[0].Cookie != w.Cookie() {
				return fmt.Errorf("native watcher list before the timeout differs: %+v %v", listed, err)
			}
			return nil
		})
		if elapsed < (timeout-1)*time.Second {
			t.Fatalf("DISCONNECT after %s, before the %ds timeout", elapsed, timeout)
		}
		listed, err := watchReconnectList(ctx, name)
		if err != nil || len(listed.Entries) != 0 {
			t.Fatal("native watcher list still holds the timed-out registration", listed, err)
		}
		// The connection itself stays usable for other requests.
		if _, err := o.Request(ctx, requestFor(route, osd.Operation{Code: osd.Stat})); err != nil {
			t.Fatal("connection after the watch timeout", err)
		}
		t.Logf("DISCONNECT %s after registration with a %ds timeout", elapsed.Round(100*time.Millisecond), timeout)
	})

	t.Run("object deleted by another client", func(t *testing.T) {
		name := seeded.Objects[1]
		route := place(name)
		o, err := osd.Open(ctx, c, osd.Target{ID: route.ID, Address: route.Address})
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(o)
		create := requestFor(route, osd.Operation{Code: osd.WriteFull, Length: 4, Data: []byte("gone")})
		create.ModificationTime = osd.Time{Seconds: 1700003300}
		if _, err := o.Request(ctx, create); err != nil {
			t.Fatal("create", err)
		}
		w, _, err := o.WatchObject(ctx, requestFor(route), osd.WatchOptions{TimeoutSeconds: 30})
		if err != nil {
			t.Fatal("watch", err)
		}
		defer cleanuptest.Close(w)
		options := integrationOptions(t)
		options.EnableOSD = true
		if modern {
			options.OSDProfile = replicatedPGFixtureOSDProfile(t)
		}
		deleter, err := control.Dial(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(deleter)
		d, err := osd.Open(ctx, deleter, osd.Target{ID: route.ID, Address: route.Address})
		if err != nil {
			t.Fatal(err)
		}
		remove := requestFor(route, osd.Operation{Code: osd.Delete})
		remove.ModificationTime = osd.Time{Seconds: 1700003301}
		if _, err := d.Request(ctx, remove); err != nil {
			t.Fatal("delete by the other client", err)
		}
		elapsed := expectDisconnect(t, w, 20*time.Second, nil)
		if state := owned(ctx, "observe", omapWriteInput{Object: name}).State; state.Code != -2 {
			t.Fatal("native object survived the delete", state.Code)
		}
		t.Logf("DISCONNECT %s after the other client's delete", elapsed.Round(time.Millisecond))
	})
}

// Time the first Next independently of the native list. A slow list must
// neither shorten the measured interval nor mask an early queued event.
func observeWatchDisconnect(ctx context.Context, next func(context.Context) (osd.WatchEvent, error), verify func() error) (osd.WatchEvent, time.Duration, error) {
	started := time.Now()
	if verify == nil {
		event, err := next(ctx)
		return event, time.Since(started), err
	}
	wait, cancel := context.WithCancel(ctx)
	defer cancel()
	var event osd.WatchEvent
	var elapsed time.Duration
	var err error
	done := make(chan struct{})
	go func() {
		defer close(done)
		event, err = next(wait)
		elapsed = time.Since(started)
	}()
	if checkErr := verify(); checkErr != nil {
		cancel()
		<-done
		return osd.WatchEvent{}, 0, checkErr
	}
	<-done
	return event, elapsed, err
}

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
