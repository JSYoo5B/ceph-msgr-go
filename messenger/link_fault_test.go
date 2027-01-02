package messenger

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// A frame the writer cannot encode ends the link once instead of
// redialing for a write that fails again.
func TestUnwritableFrameEndsTheLink(t *testing.T) {
	key := messengertest.Key(t, cephx.AES256K, 0x74)
	var dials atomic.Int32
	a := newMonEndpoint(t, 0, key, func(c *LosslessConfig) {
		dial := c.Dial
		c.Dial = func(ctx context.Context, address ceph.Address) (net.Conn, error) {
			dials.Add(1)
			return dial(ctx, address)
		}
	})
	b := newMonEndpoint(t, 1, key, nil)
	la := a.dial(t, b)
	b.published(t)
	// Send refuses such a message; queue it as a defect past that check would.
	o := &Outbound{generation: 1, done: make(chan struct{}), message: message.Message{Type: 1, Version: 1, Front: make([]byte, 2<<20)}}
	la.mu.Lock()
	la.queue = append(la.queue, o)
	la.poke()
	la.mu.Unlock()
	select {
	case <-la.Done():
	case <-time.After(2 * time.Second):
		t.Fatalf("link still open after %d dials", dials.Load())
	}
	if !errors.Is(la.Err(), wire.ErrLimit) || dials.Load() != 1 {
		t.Fatalf("cause %v after %d dials", la.Err(), dials.Load())
	}
}

func TestTerminalReaderRemovesOnlyItsLink(t *testing.T) {
	for _, reason := range []string{"size", "overflow", "decode", "replacement"} {
		t.Run(reason, func(t *testing.T) {
			r := decisionRegistry(t, StatefulServer)
			l := decisionLink(r, linkReady)
			var frames bytes.Buffer
			w := transport.NewWriter(&frames, 0)
			first := message.Message{Sequence: 1, Front: []byte("accepted")}
			second := message.Message{Sequence: 2}
			want := ErrLinkOverflow
			switch reason {
			case "size":
				second.Data = make([]byte, r.config.MessageLimit)
			case "overflow":
				r.config.MaxInboundMessages = 1
			default:
				want = ErrLinkMessageRefused
				r.config.DecodeSession = func(_ *Link, _ LinkIdentity, m message.Message) (any, error) {
					if m.Sequence == 2 {
						return nil, errors.New("refused")
					}
					return nil, nil
				}
			}
			for _, m := range []message.Message{first, second} {
				if err := w.Write(transport.MessageFrame(m)); err != nil {
					t.Fatal(err)
				}
			}
			tr := &Transport{reader: transport.NewReader(&frames, r.config.MessageLimit)}
			var replacement *Link
			if reason == "replacement" {
				// Hold off registry removal until the same address has a new owner.
				r.mu.Lock()
				r.wg.Add(1)
				go l.readLoop(tr, l.attempt)
				select {
				case <-l.Done():
					replacement = r.newLinkLocked([]ceph.Address{highAddress})
					r.mu.Unlock()
				case <-time.After(3 * time.Second):
					r.mu.Unlock()
					t.Fatal("reader failed to close link")
				}
				r.wg.Wait()
			} else {
				r.wg.Add(1)
				l.readLoop(tr, l.attempt)
			}
			if !errors.Is(l.Err(), want) || r.links[l.key] != replacement {
				t.Fatalf("cause %v, registry size %d", l.Err(), len(r.links))
			}
			if m := next(t, l); string(m.Message.Front) != "accepted" {
				t.Fatal("lost accepted message")
			}
		})
	}
}
