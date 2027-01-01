package osd

import (
	"bytes"
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type monOSDMapsTestSubscription struct {
	next     uint64
	flags    byte
	hostname string
	all      map[string]uint64
}

type monOSDMapsTestPeer struct {
	conn          net.Conn
	sends         chan clienttest.MapSend
	subscriptions chan monOSDMapsTestSubscription
	commands      chan message.Message
	requests      chan message.Message
	done          chan struct{}
	errors        chan error
}

// The peer observes MMonSubscribe independently of the subscription encoder and uses
// a reference MOSDMap envelope. Authentication
// and framing share the synthetic peer; real Ceph remains the wire oracle.
func (p *monOSDMapsTestPeer) serve(early bool) {
	defer close(p.done)
	defer cleanuptest.Close(p.conn)
	r, w, err := clienttest.Authenticate(p.conn, clienttest.Peer{Role: 1})
	if err != nil {
		p.errors <- err
		return
	}
	type incoming struct {
		frame transport.Frame
		err   error
	}
	// Keep reading ACKs while the sole writer publishes unsolicited admission
	// frames, rather than coupling both net.Pipe directions through the owner.
	frames, abort, drained := make(chan incoming, 16), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(drained)
		for {
			frame, err := r.Read()
			select {
			case frames <- incoming{frame, err}:
			case <-abort:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	defer func() { close(abort); _ = p.conn.Close(); <-drained }()
	var sequence uint64
	send := func(m message.Message) error {
		sequence++
		m.Sequence, m.Priority = sequence, 127
		return w.Write(transport.MessageFrame(m))
	}
	if early {
		// A recovering candidate has not established cluster/release identity.
		if send(message.Message{Type: ceph.OSDMapMessage, Version: 1, CompatVersion: 1, Front: []byte{0}}) != nil {
			return
		}
	}
	// Admit only in response to the actual setup request. An unsolicited
	// MonMap can finish private admission before its queued GetMonMap writes;
	// setup-context release then legitimately drops that unnecessary request.
	admitted := false
	admit := func() error {
		for _, payload := range []message.Message{
			{Type: ceph.MonMapMessage, Version: 1, Front: clienttest.MonMap(20, [16]byte{1})},
			{Type: ceph.MgrMapMessage, Version: 1, Front: clienttest.MgrMap(1, 99, 6800)},
		} {
			if err := send(payload); err != nil {
				return err
			}
		}
		admitted = true
		return nil
	}
	for {
		select {
		case request := <-p.sends:
			err := send(request.Message)
			request.Result <- err
			if err != nil {
				return
			}
		case got := <-frames:
			if got.err != nil {
				return
			}
			if got.frame.Tag != transport.Message {
				continue
			}
			m, err := transport.DecodeMessage(got.frame)
			if err != nil {
				p.errors <- err
				return
			}
			select {
			case p.requests <- m:
			default:
				p.errors <- errors.New("MON test peer queue full for requests")
				return
			}
			if m.Type == ceph.MonGetMapMessage { // Private operations explicitly admit this MON.
				if admit() != nil {
					return
				}
				continue
			}
			if m.Type == ceph.MonGetOSDMapMessage { // MMonGetOSDMap: the test supplies a raw reply.
				continue
			}
			if m.Type == ceph.SubscribeMessage {
				d := wire.NewDecoder(m.Front)
				count := d.U32()
				if count > 8 || m.Version != 3 || m.CompatVersion != 1 || m.Transaction != 0 || len(m.Middle) != 0 || len(m.Data) != 0 {
					p.errors <- errors.New("unexpected MON subscription header")
					return
				}
				sub := monOSDMapsTestSubscription{all: make(map[string]uint64)}
				var present bool
				for range count {
					name, next, flags := d.String(), d.U64(), d.U8()
					sub.all[name] = next
					if name == "osdmap" {
						present, sub.next, sub.flags = true, next, flags
					}
				}
				sub.hostname = d.String()
				if err := d.Done(); err != nil {
					p.errors <- err
					return
				}
				if !admitted {
					if _, base := sub.all["monmap"]; !base {
						p.errors <- errors.New("OSD map subscription preceded MON admission request")
						return
					}
					if admit() != nil {
						return
					}
				}
				if present {
					select {
					case p.subscriptions <- sub:
					default:
						p.errors <- errors.New("MON test peer queue full for subscriptions")
						return
					}
				}
				continue
			}
			if m.Type != ceph.MonCommandMessage {
				p.errors <- errors.New("unexpected MON request outside subscription/command")
				return
			}
			select {
			case p.commands <- m:
			default:
				p.errors <- errors.New("MON test peer queue full for commands")
				return
			}
			if strings.Contains(string(m.Front), "hold mutation") {
				continue
			}
			e := wire.Encoder{}
			codec.PaxosPrefix(&e, 0)
			e.U32(0)
			e.String("MON map-side status")
			e.U32(0)
			if send(message.Message{Type: ceph.MonCommandReplyMessage, Version: 1, CompatVersion: 1, Transaction: m.Transaction, Front: e.Data, Data: []byte{0, 255, 7}}) != nil {
				return
			}
		}
	}
}

func (p *monOSDMapsTestPeer) send(t *testing.T, ctx context.Context, m message.Message) {
	t.Helper()
	request := clienttest.MapSend{Message: m, Result: make(chan error, 1)}
	select {
	case p.sends <- request:
	case err := <-p.errors:
		t.Fatal("MON OSD map peer failed", err)
	case <-p.done:
		t.Fatal("MON OSD map peer stopped before send")
	case <-ctx.Done():
		t.Fatal("MON OSD map send did not start", ctx.Err())
	}
	select {
	case err := <-request.Result:
		if err != nil {
			t.Fatal("MON OSD map send failed", err)
		}
	case <-ctx.Done():
		t.Fatal("MON OSD map send did not finish", ctx.Err())
	}
}

func (p *monOSDMapsTestPeer) subscription(t *testing.T, ctx context.Context, next uint64) {
	t.Helper()
	select {
	case sub := <-p.subscriptions:
		if sub.next != next || sub.flags != 0 || sub.hostname != "map-test-host" || len(sub.all) != 1 || sub.all["osdmap"] != next {
			t.Fatal("OSD subscription lost its cursor/flags/hostname or added unrelated keys", sub, next)
		}
	case err := <-p.errors:
		t.Fatal("MON OSD map peer failed", err)
	case <-ctx.Done():
		t.Fatal("OSD map subscription not observed", next, ctx.Err())
	}
}

func monOSDMapsTestFixture(t *testing.T, wrap ...func(int, net.Conn) net.Conn) (*control.Client, context.Context, <-chan *monOSDMapsTestPeer) {
	t.Helper()
	return monOSDMapsTestConnections(t, net.Pipe, wrap...)
}

func monOSDMapsTestConnections(t *testing.T, pair func() (net.Conn, net.Conn), wrap ...func(int, net.Conn) net.Conn) (*control.Client, context.Context, <-chan *monOSDMapsTestPeer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	options := controltest.Options(t, 20, [16]byte{1})
	options.Hostname, options.MaxFrameSize, options.MaxInFlight = "map-test-host", 64<<10, 1
	dial := options.DialContext
	peers := make(chan *monOSDMapsTestPeer, 16)
	var mu sync.Mutex
	var all []*monOSDMapsTestPeer
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if !strings.HasSuffix(endpoint, ":3300") {
			return dial(ctx, network, endpoint)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		client, server := pair()
		p := &monOSDMapsTestPeer{conn: server, sends: make(chan clienttest.MapSend), subscriptions: make(chan monOSDMapsTestSubscription, 8), commands: make(chan message.Message, 128), requests: make(chan message.Message, 128), done: make(chan struct{}), errors: make(chan error, 8)}
		mu.Lock()
		index := len(all)
		early := index != 0
		all = append(all, p)
		mu.Unlock()
		for _, wrapConn := range wrap {
			client = wrapConn(index, client)
		}
		select {
		case peers <- p:
			go p.serve(early)
		default:
			cleanuptest.Close(server)
			cleanuptest.Close(client)
			close(p.done)
			return nil, errors.New("unexpected MON dial filled the test peer queue")
		}
		return client, nil
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		cancel()
		t.Fatal("admit MON OSD map fixture", err)
	}
	t.Cleanup(func() {
		cancel()
		_ = c.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, p := range all {
			_ = p.conn.Close()
			select {
			case <-p.done:
				select {
				case err := <-p.errors:
					peertest.Check(t, err)
				default:
				}
			case <-time.After(time.Second):
				t.Error("MON OSD map peer did not terminate")
			}
		}
	})
	return c, ctx, peers
}

func monOSDMapsTestNextPeer(t *testing.T, ctx context.Context, peers <-chan *monOSDMapsTestPeer) *monOSDMapsTestPeer {
	t.Helper()
	select {
	case p := <-peers:
		return p
	case <-ctx.Done():
		t.Fatal("MON OSD map recovery did not dial a new peer", ctx.Err())
		return nil
	}
}

func monOSDMapsTestBarrier(t *testing.T, ctx context.Context, c *control.Client) {
	t.Helper()
	result, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)})
	if err != nil || result.Code != 0 || result.Message != "MON map-side status" || !bytes.Equal(result.Data, []byte{0, 255, 7}) {
		t.Fatal("MON OSD map handling blocked or changed command output", result, err)
	}
}
