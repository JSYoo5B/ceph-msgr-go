package osd

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func preflightConnection() *Connection {
	o := backoffUnitConnection()
	o.features = nativeReplyV8Connection(control.OSDProfileReplicatedPG).features
	return o
}

// Supply the common v8 envelope for tests focused on operation policy.
func (o *Connection) checkOptions(r Request) error {
	if r.MapEpoch == 0 {
		r.MapEpoch = 17
	}
	if r.Object.Name == "" {
		r.Object = Object{Pool: 7, Name: "object"}
	}
	var placement Placement
	if r.Placement != nil {
		placement = *r.Placement
	}
	placement.PG.Pool = uint64(r.Object.Pool)
	placement.Primary = o.target.ID
	r.Placement = &placement
	in, err := o.requestInput(r)
	if err != nil {
		return err
	}
	_, err = o.prepare(in, r.Placement)
	return err
}

// A valid public request reaches the occupied call slot. Cancel only once
// AcquireCall has started waiting, before any MON or writer work can begin.
func requirePreflightRefusal(t *testing.T, o *Connection, r Request, edit func(*Request), want error) {
	t.Helper()
	o.client.core.Calls = make(chan struct{}, 1)
	o.client.core.Calls <- struct{}{}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	observed := &osdMapsWaitContext{Context: ctx, waiting: make(chan struct{})}
	done := make(chan error, 1)
	go func() { _, err := o.Request(observed, r); done <- err }()
	select {
	case err := <-done:
		t.Fatal("base request did not reach the call slot", err)
	case <-observed.waiting:
		cancel()
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := clienttest.Receive(t, done); !errors.Is(err, context.Canceled) {
		t.Fatal("base request at call slot", err)
	}

	edit(&r)
	// A malformed retry can also fail later in submission identity validation.
	// Require the edited request to fail before that fallback is reachable.
	err := o.validatePlacement(r)
	if err == nil {
		in, inputErr := o.requestInput(r)
		err = inputErr
		if err == nil {
			_, err = o.prepare(in, r.Placement)
		}
	}
	if !errors.Is(err, want) {
		t.Fatalf("edited preflight got %v, want %v", err, want)
	}
	rejected, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	result, err := o.Request(rejected, r)
	var unknown *messenger.OutcomeUnknownError
	if !errors.Is(err, want) || errors.As(err, &unknown) || result.Submission != (Submission{}) || o.client.osdConns().next.Load() != 0 || len(o.client.core.Calls) != 1 {
		t.Fatal("edited request lost refusal or consumed shared admission", result.Submission, err)
	}
}
