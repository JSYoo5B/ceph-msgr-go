package control

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type fanoutAdmissionContext struct {
	context.Context
	registered atomic.Bool
	check      func() error
}

func (c *fanoutAdmissionContext) Done() <-chan struct{} {
	c.registered.Store(true)
	return c.Context.Done()
}

func (c *fanoutAdmissionContext) Err() error {
	if c.registered.Load() {
		return c.check()
	}
	return c.Context.Err()
}

func TestMalformedReplyMarksAllAffectedCalls(t *testing.T) {
	for _, mgr := range []bool{false, true} {
		name := "MON"
		if mgr {
			name = "MGR"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			fsid := [16]byte{1}
			options := mockOptions(t, 20, fsid)
			blockedSent, malformedReady, queuedReady := make(chan struct{}), make(chan struct{}), make(chan struct{})
			allowReply, allowAdmission := make(chan struct{}), make(chan struct{})
			var replyOnce, admissionOnce sync.Once
			releaseReply := func() { replyOnce.Do(func() { close(allowReply) }) }
			releaseAdmission := func() { admissionOnce.Do(func() { close(allowAdmission) }) }
			// Release barriers before Close waits for the writer and mock peer.
			defer releaseReply()
			defer releaseAdmission()
			var commands atomic.Uint32
			options.DialContext = func(dialCtx context.Context, _, endpoint string) (net.Conn, error) {
				client, peer := net.Pipe()
				role, id := uint8(1), uint64(0)
				if strings.HasSuffix(endpoint, ":6800") {
					role, id = 16, 99
				}
				cfg := clienttest.Peer{Action: clienttest.ControlScript, Role: role, ID: id,
					Command: func(m message.Message) {
						commands.Add(1)
						if strings.Contains(string(m.Front), "block") {
							close(blockedSent)
						}
					},
					Reply: func(m *message.Message) {
						m.Front = m.Front[:len(m.Front)-1]
						close(malformedReady)
						select {
						case <-allowReply:
						case <-ctx.Done():
						}
					},
				}
				if role == 1 {
					cfg.FSID, cfg.Release = fsid, 20
				}
				clienttest.DaemonUntilDisconnect(t, peer, cfg)
				return client, dialCtx.Err()
			}
			c, err := Dial(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { releaseReply(); releaseAdmission(); _ = c.Close() }()
			call := c.MonCommand
			if mgr {
				call = c.MgrCommand
			}
			started := make(chan error, 1)
			go func() {
				_, err := call(ctx, ceph.Command{JSON: []byte(`{"prefix":"block"}`)})
				started <- err
			}()
			await := func(ch <-chan struct{}) {
				t.Helper()
				select {
				case <-ch:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			await(blockedSent)
			input := []byte{0, 255, 1, 0}
			type commandResult struct {
				result ceph.Result
				err    error
			}
			malformed := make(chan commandResult, 1)
			go func() {
				result, err := call(ctx, ceph.Command{JSON: []byte(`{"prefix":"mutation"}`), Input: input})
				malformed <- commandResult{result, err}
			}()
			await(malformedReady)
			c.core.Mu.Lock()
			s := c.core.Mon
			if mgr {
				s = c.core.Mgr
			}
			c.core.Mu.Unlock()
			// Call observes Done when selecting on its send queue. Hold the
			// writer's admission after registration, before any bytes are sent.
			var readyOnce sync.Once
			queuedContext := &fanoutAdmissionContext{Context: ctx, check: func() error {
				readyOnce.Do(func() { close(queuedReady) })
				select {
				case <-allowAdmission:
				case <-ctx.Done():
				}
				return ctx.Err()
			}}
			queued := make(chan error, 1)
			go func() {
				typ := ceph.MonCommandMessage
				if mgr {
					typ = ceph.MgrCommandMessage
				}
				_, err := s.Call(queuedContext, message.Message{Type: typ})
				queued <- err
			}()
			await(queuedReady)
			releaseReply()
			assertCause := func(err error, uncertain bool) {
				t.Helper()
				var unknown *messenger.OutcomeUnknownError
				if !errors.Is(err, message.ErrFrame) || !errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &unknown) != uncertain || testcluster.IsRecoveryError(err) {
					t.Fatalf("malformed reply lost cause or transmission outcome (uncertain=%v): %v", uncertain, err)
				}
			}
			var trigger commandResult
			select {
			case trigger = <-malformed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			assertCause(trigger.err, true)
			if !bytes.Equal(trigger.result.Data, input) {
				t.Fatal("malformed reply lost raw output", trigger.result.Data)
			}
			assertCause(admissionResult(t, ctx, started), true)
			assertCause(admissionResult(t, ctx, queued), false)
			assertCause(s.Err(), false)
			releaseAdmission()
			s.Wait()
			if commands.Load() != 2 {
				t.Fatal("unstarted request was sent or uncertain command replayed", commands.Load())
			}
		})
	}
}
