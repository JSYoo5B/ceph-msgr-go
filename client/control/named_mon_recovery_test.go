package control

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/netip"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestNamedMonitorExactNameAndUnusableAddressesDoNotFallback(t *testing.T) {
	f := namedTestFixtureFor(t, namedTestAddressB(), nil, nil)
	for _, name := range []string{"unknown", "mon.b", "1", "*", " b", "b ", "B", ""} {
		_, err := f.c.MonTellTo(f.ctx, name, ceph.Command{JSON: []byte(`{"prefix":"version"}`)})
		namedTestKnown(t, err)
		if !errors.Is(err, ErrMonitorNotFound) || f.namedDials.Load() != 0 || f.monDials.Load() != 1 {
			t.Fatal("name was normalized or routed to another monitor", name, err)
		}
	}
	namedTestPrimaryHealthy(t, f)
	for _, addresses := range [][]ceph.Address{
		{{Type: 1, Endpoint: netip.MustParseAddrPort("192.0.2.2:6789")}},
		{{Type: 2}},
		{},
	} {
		t.Run("no usable v2", func(t *testing.T) {
			f := namedTestFixtureFor(t, namedTestAddressB(), func(_ *Options, members []namedTestMember) { members[1].addresses = addresses }, nil)
			_, err := f.c.MonTellTo(f.ctx, "b", ceph.Command{JSON: []byte(`{"prefix":"version"}`)})
			namedTestKnown(t, err)
			if f.namedDials.Load() != 0 || f.monDials.Load() != 1 {
				t.Fatal("unusable named target silently used another MON", err)
			}
		})
	}
}

func TestNamedMonitorAdmissionRejectsInvalidTargetBeforeTell(t *testing.T) {
	for _, failure := range []string{"FSID", "release", "header", "truncated", "missing", "renamed", "nonce", "flow", "scope", "family"} {
		run := func(t *testing.T) {
			address := ceph.Address{Type: 2, Nonce: 7, Endpoint: netip.MustParseAddrPort("[::ffff:192.0.2.2]:3301"), FlowInfo: 0x10203040, ScopeID: 3}
			f := namedTestFixtureFor(t, address, nil, func(p *namedTestPeer) {
				fsid, release, name, changed := [16]byte{1}, byte(20), "b", address
				switch failure {
				case "FSID":
					fsid[0] = 2
				case "release":
					release = 16
				case "header":
					p.mapMessage.Version, p.mapMessage.CompatVersion = 2, 2
				case "missing":
					p.mapMissing = true
				case "renamed":
					name = "renamed"
				case "nonce":
					changed.Nonce++
				case "flow":
					changed.FlowInfo++
				case "scope":
					changed.ScopeID++
				case "family":
					changed.Endpoint = netip.AddrPortFrom(changed.Endpoint.Addr().Unmap(), changed.Endpoint.Port())
				}
				p.mapMessage.Front = namedTestMap(fsid, release, []namedTestMember{{name, []ceph.Address{changed}}})
				if failure == "truncated" {
					p.mapMessage.Front = p.mapMessage.Front[:len(p.mapMessage.Front)-1]
				}
			})
			if err := f.c.WaitMgrReady(f.ctx); err != nil {
				t.Fatal(err)
			}
			before := f.c.Snapshot()
			operation := f.ctx
			stop := func() {}
			if failure == "missing" {
				operation, stop = context.WithTimeout(f.ctx, 300*time.Millisecond)
			}
			_, err := f.c.MonTellTo(operation, "b", ceph.Command{JSON: []byte(`{"prefix":"mutation"}`)})
			stop()
			namedTestKnown(t, err)
			want := error(ErrMonitorTargetChanged)
			switch failure {
			case "FSID":
				want = transport.ErrAuthentication
			case "release":
				want = ceph.ErrRelease
			case "header":
				want = wire.ErrVersion
			case "truncated":
				want = io.ErrUnexpectedEOF
			case "missing":
				want = context.DeadlineExceeded
			}
			p := namedTestTarget(t, f)
			p.next(t, f.ctx, ceph.MonGetMapMessage)
			if !errors.Is(err, want) || p.tellCount.Load() != 0 || f.namedDials.Load() != 1 || !reflect.DeepEqual(before, f.c.Snapshot()) {
				t.Fatal("invalid directed admission changed the primary or transmitted Tell", failure, err, p.tellCount.Load(), before, f.c.Snapshot())
			}
			if (failure == "header" || failure == "truncated") && !errors.Is(err, message.ErrFrame) {
				t.Fatal("invalid named map lost message/decode provenance", err)
			}
			namedTestPrimaryHealthy(t, f)
		}
		t.Run(failure, func(t *testing.T) { synctest.Test(t, run) })
	}
}

func TestNamedMonitorWireTargetRetainsAddressFamilyScopeAndFlow(t *testing.T) {
	for _, address := range []ceph.Address{
		namedTestAddressB(),
		{Type: 2, Nonce: 9, Endpoint: netip.MustParseAddrPort("[::ffff:192.0.2.2]:3301"), FlowInfo: 0x12345678, ScopeID: 3},
		{Type: 2, Nonce: 10, Endpoint: netip.MustParseAddrPort("[fe80::2]:3301"), FlowInfo: 0x87654321, ScopeID: 4},
	} {
		t.Run(address.Endpoint.String(), func(t *testing.T) {
			f := namedTestFixtureFor(t, address, nil, nil)
			if _, err := f.c.MonTellTo(f.ctx, "b", ceph.Command{JSON: []byte(`{"prefix":"version"}`)}); err != nil {
				t.Fatal("exact independent SERVER_IDENT address was rejected", address, err)
			}
			p := namedTestTarget(t, f)
			p.next(t, f.ctx, ceph.MonGetMapMessage)
			p.next(t, f.ctx, ceph.TellCommandMessage)
			if p.tellCount.Load() != 1 || f.monDials.Load() != 1 {
				t.Fatal("wire address was normalized or primary was replaced")
			}
		})
	}
}

func TestNamedMonitorValidatesBeforeSlotAndDefersInputCopyAndDial(t *testing.T) {
	f := namedTestFixtureFor(t, namedTestAddressB(), func(o *Options, _ []namedTestMember) { o.MaxInFlight = 1 }, nil)
	held, cancelHeld := context.WithCancel(f.ctx)
	defer cancelHeld()
	first := make(chan error, 1)
	go func() {
		_, err := f.c.MonCommand(held, ceph.Command{JSON: []byte(`{"prefix":"hold primary mutation"}`)})
		first <- err
	}()
	f.primary.next(t, f.ctx, ceph.MonCommandMessage)
	if _, err := f.c.MonTellTo(f.ctx, "b", ceph.Command{JSON: []byte(`invalid JSON`)}); err == nil || !strings.Contains(err.Error(), "string prefix") {
		t.Fatal("invalid command waited for a slot", err)
	}
	queued, cancelQueued := context.WithCancel(f.ctx)
	waiterReady := make(chan struct{}, 1)
	waiter := clienttest.ObserveWait(queued, waiterReady)
	second := make(chan error, 1)
	go func() {
		_, err := f.c.MonTellTo(waiter, "b", ceph.Command{JSON: []byte(`{"prefix":"version"}`)})
		second <- err
	}()
	select {
	case <-waiterReady:
	case <-f.ctx.Done():
		t.Fatal("named tell did not wait for shared command slot", f.ctx.Err())
	}
	cancelQueued()
	if err := admissionResult(t, f.ctx, second); !errors.Is(err, context.Canceled) {
		t.Fatal("queued named command did not honor cancellation", err)
	}
	if f.namedDials.Load() != 0 {
		t.Fatal("queued named command opened a socket")
	}
	input := []byte("before")
	copyWaiterReady := make(chan struct{}, 1)
	copyWaiter := clienttest.ObserveWait(f.ctx, copyWaiterReady)
	finished := make(chan error, 1)
	go func() {
		_, err := f.c.MonTellTo(copyWaiter, "b", ceph.Command{JSON: []byte(`{"prefix":"version"}`), Input: input})
		finished <- err
	}()
	select {
	case <-copyWaiterReady:
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	// Done() signals the actual occupied-slot select. No input copy may occur
	// until that slot is released; changing caller bytes here is synchronized.
	copy(input, "after!")
	cancelHeld()
	var unknown *messenger.OutcomeUnknownError
	if err := admissionResult(t, f.ctx, first); !errors.As(err, &unknown) {
		t.Fatal("held mutation lost unknown outcome", err)
	}
	if err := admissionResult(t, f.ctx, finished); err != nil {
		t.Fatal(err)
	}
	p := namedTestTarget(t, f)
	p.next(t, f.ctx, ceph.MonGetMapMessage)
	if request := p.next(t, f.ctx, ceph.TellCommandMessage); !bytes.Equal(request.Data, []byte("after!")) {
		t.Fatal("named command copied input before admission", request.Data)
	}
}

func TestNamedMonitorMalformedRepliesPreserveRawOutputWithoutReplay(t *testing.T) {
	for _, mode := range []string{"truncated", "compatibility"} {
		t.Run(mode, func(t *testing.T) {
			f := namedTestFixtureFor(t, namedTestAddressB(), nil, func(p *namedTestPeer) {
				p.reply = func(reply *message.Message) {
					if mode == "truncated" {
						reply.Front = reply.Front[:len(reply.Front)-1]
					} else {
						reply.Version, reply.CompatVersion = 2, 2
					}
				}
			})
			input := []byte{0, 255, '\r', '\n'}
			result, err := f.c.MonTellTo(f.ctx, "b", ceph.Command{JSON: []byte(`{"prefix":"mutation"}`), Input: input})
			var unknown *messenger.OutcomeUnknownError
			cause := error(io.ErrUnexpectedEOF)
			if mode == "compatibility" {
				cause = wire.ErrVersion
			}
			if !errors.As(err, &unknown) || !errors.Is(err, message.ErrFrame) || !errors.Is(err, cause) || !bytes.Equal(result.Data, input) {
				t.Fatal("malformed named reply lost raw data or unknown/protocol cause", result, err)
			}
			p := namedTestTarget(t, f)
			p.next(t, f.ctx, ceph.MonGetMapMessage)
			p.next(t, f.ctx, ceph.TellCommandMessage)
			namedTestPrimaryHealthy(t, f)
			if f.namedDials.Load() != 1 || p.tellCount.Load() != 1 {
				t.Fatal("uncertain named mutation was replayed or failed over")
			}
		})
	}
}

func TestNamedMonitorCancellationAndCloseKeepExecutionUncertainty(t *testing.T) {
	for _, mode := range []string{"cancel", "Close", "disconnect"} {
		t.Run(mode, func(t *testing.T) {
			f := namedTestFixtureFor(t, namedTestAddressB(), nil, nil)
			canceled, stopCanceled := context.WithCancel(f.ctx)
			stopCanceled()
			if _, err := f.c.MonTellTo(canceled, "unknown", ceph.Command{}); !errors.Is(err, context.Canceled) || f.namedDials.Load() != 0 {
				t.Fatal("pre-canceled named tell reached admission", err)
			}
			operation, cancel := context.WithCancel(f.ctx)
			defer cancel()
			finished := make(chan error, 1)
			command := []byte(`{"prefix":"hold mutation"}`)
			if mode == "disconnect" {
				command = []byte(`{"prefix":"drop mutation"}`)
			}
			go func() {
				_, err := f.c.MonTellTo(operation, "b", ceph.Command{JSON: command})
				finished <- err
			}()
			p := namedTestTarget(t, f)
			p.next(t, f.ctx, ceph.MonGetMapMessage)
			p.next(t, f.ctx, ceph.TellCommandMessage)
			want := error(context.Canceled)
			switch mode {
			case "Close":
				want = messenger.ErrClosed
				if err := f.c.Close(); err != nil {
					t.Fatal(err)
				}
			case "cancel":
				cancel()
			default:
				want = io.EOF
			}
			var unknown *messenger.OutcomeUnknownError
			if err := admissionResult(t, f.ctx, finished); (!errors.Is(err, want) && (mode != "disconnect" || !errors.Is(err, io.ErrClosedPipe))) || !errors.As(err, &unknown) {
				t.Fatal("started named mutation lost cancellation/shutdown uncertainty", err)
			}
			select {
			case <-p.done:
			case <-f.ctx.Done():
				t.Fatal("named session outlived canceled operation", f.ctx.Err())
			}
			if f.namedDials.Load() != 1 || p.tellCount.Load() != 1 {
				t.Fatal("canceled uncertain named mutation was replayed")
			}
			if mode != "Close" {
				namedTestPrimaryHealthy(t, f)
			} else {
				if _, err := f.c.MonTellTo(f.ctx, "unknown", ceph.Command{JSON: []byte("invalid")}); !errors.Is(err, messenger.ErrClosed) {
					t.Fatal("closed named tell validated input/name first", err)
				}
			}
		})
	}
}

func TestNamedMonitorUnrelatedLateReplyCannotCompletePendingTell(t *testing.T) {
	f := namedTestFixtureFor(t, namedTestAddressB(), nil, nil)
	completed := make(chan struct {
		result ceph.Result
		err    error
	}, 1)
	go func() {
		result, err := f.c.MonTellTo(f.ctx, "b", ceph.Command{JSON: []byte(`{"prefix":"hold reply"}`)})
		completed <- struct {
			result ceph.Result
			err    error
		}{result, err}
	}()
	p := namedTestTarget(t, f)
	p.next(t, f.ctx, ceph.MonGetMapMessage)
	request := p.next(t, f.ctx, ceph.TellCommandMessage)
	front := namedTestString(binary.LittleEndian.AppendUint32(nil, 0), "actual reply")
	// An independently encoded late/unrelated TID arrives first. It must not
	// establish this command's outcome; a following matching reply owns it.
	p.send(t, f.ctx, message.Message{Type: ceph.TellCommandReplyMessage, Version: 1, CompatVersion: 1, Transaction: request.Transaction + 17, Front: front, Data: []byte("unrelated")})
	p.send(t, f.ctx, message.Message{Type: ceph.TellCommandReplyMessage, Version: 1, CompatVersion: 1, Transaction: request.Transaction, Front: front, Data: []byte{0, 255, 1}})
	select {
	case got := <-completed:
		if got.err != nil || got.result.Code != 0 || got.result.Message != "actual reply" || !bytes.Equal(got.result.Data, []byte{0, 255, 1}) {
			t.Fatal("unrelated named-session reply completed a different TID", got.result, got.err)
		}
	case <-f.ctx.Done():
		t.Fatal("matching directed reply did not complete", f.ctx.Err())
	}
	namedTestPrimaryHealthy(t, f)
}

func TestNamedMonitorUnavailableTargetDoesNotTryAnotherMember(t *testing.T) {
	f := namedTestFixtureFor(t, namedTestAddressB(), nil, func(p *namedTestPeer) { p.dropAuth = true })
	_, err := f.c.MonTellTo(f.ctx, "b", ceph.Command{JSON: []byte(`{"prefix":"mutation"}`)})
	namedTestKnown(t, err)
	if f.namedDials.Load() != 1 || f.monDials.Load() != 1 {
		t.Fatal("unavailable named target was replaced with a different MON", err)
	}
	namedTestPrimaryHealthy(t, f)
}

func TestNamedMonitorReplyWaitOutlivesEndpointSetupDeadline(t *testing.T) {
	synctest.Test(t, testNamedMonitorReplyWaitOutlivesEndpointSetupDeadline)
}

func testNamedMonitorReplyWaitOutlivesEndpointSetupDeadline(t *testing.T) {
	f := namedTestFixtureFor(t, namedTestAddressB(), func(o *Options, _ []namedTestMember) { o.ConnectTimeout = 250 * time.Millisecond }, nil)
	finished := make(chan error, 1)
	go func() {
		_, err := f.c.MonTellTo(f.ctx, "b", ceph.Command{JSON: []byte(`{"prefix":"hold long reply"}`)})
		finished <- err
	}()
	p := namedTestTarget(t, f)
	p.next(t, f.ctx, ceph.MonGetMapMessage)
	request := p.next(t, f.ctx, ceph.TellCommandMessage)
	// Start this clock after transmission: it exceeds every endpoint setup
	// deadline from the already completed authentication/admission attempt.
	delay, stop := context.WithTimeout(f.ctx, 2*f.c.options.ConnectTimeout)
	defer stop()
	select {
	case err := <-finished:
		t.Fatal("endpoint setup timeout canceled an established Tell", err)
	case <-delay.Done():
	}
	front := namedTestString(binary.LittleEndian.AppendUint32(nil, 0), "long reply")
	p.send(t, f.ctx, message.Message{Type: ceph.TellCommandReplyMessage, Version: 1, CompatVersion: 1, Transaction: request.Transaction, Front: front})
	if err := admissionResult(t, f.ctx, finished); err != nil {
		t.Fatal("live caller could not wait past setup timeout", err)
	}
	namedTestPrimaryHealthy(t, f)
}

func TestNamedMonitorCloseJoinsIndependentHandshakeCleanup(t *testing.T) {
	synctest.Test(t, testNamedMonitorCloseJoinsIndependentHandshakeCleanup)
}

func testNamedMonitorCloseJoinsIndependentHandshakeCleanup(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	connections := make(chan *clienttest.CleanupConn, 1)
	f := namedTestFixtureFor(t, namedTestAddressB(), nil, func(p *namedTestPeer) {
		p.stallAuth = true
		held := &clienttest.CleanupConn{Conn: p.client, Closing: make(chan struct{}), Cleaned: make(chan struct{}), Release: release}
		p.client = held
		connections <- held
	})
	t.Cleanup(unblock) // Release before fixture cleanup waits for Client.Close.
	finished := make(chan error, 1)
	go func() {
		_, err := f.c.MonTellTo(f.ctx, "b", ceph.Command{JSON: []byte(`{"prefix":"mutation"}`)})
		finished <- err
	}()
	var held *clienttest.CleanupConn
	select {
	case held = <-connections:
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	closed := make(chan error, 1)
	go func() { closed <- f.c.Close() }()
	select {
	case <-held.Closing:
	case <-f.ctx.Done():
		t.Fatal("Close did not interrupt named handshake", f.ctx.Err())
	}
	synctest.Wait()
	select {
	case err := <-closed:
		t.Fatal("Close returned before independent connection cleanup", err)
	default:
	}
	unblock()
	if err := admissionResult(t, f.ctx, closed); err != nil {
		t.Fatal(err)
	}
	select {
	case <-held.Cleaned:
	default:
		t.Fatal("private handshake connection cleanup outlived Close")
	}
	if err := admissionResult(t, f.ctx, finished); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("unsubmitted directed command lost Close cause", err)
	} else {
		namedTestKnown(t, err)
	}
}
