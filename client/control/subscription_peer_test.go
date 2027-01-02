package control

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// subscriptionPeer serves MON map, log, configuration, digest and service map
// subscriptions on one connection. Tests control each publication.
type subscriptionPeer struct {
	*logTestPeer
	controlItems            chan map[string]uint64
	rejectGate              chan struct{}
	managerDials            chan string
	configs                 chan message.Message
	configSubscriptions     chan logTestSubscription
	digestSubscriptions     chan logTestSubscription
	serviceMapSubscriptions chan logTestSubscription
}

func (p *subscriptionPeer) serveSubscriptions(t testing.TB, early bool) {
	defer close(p.done)
	defer cleanuptest.Close(p.conn)
	r, w, err := clienttest.Authenticate(p.conn, clienttest.Peer{Role: uint8(ceph.EntityTypeMon)})
	if err != nil {
		peertest.Check(t, err)
		return
	}
	frames, stopReading := readPeerFrames(p.conn, r)
	defer stopReading()
	var sequence uint64
	send := func(m message.Message) error {
		sequence++
		m.Sequence, m.Priority = sequence, 127
		return w.Write(transport.MessageFrame(m))
	}
	if p.rejectGate != nil {
		select {
		case got := <-frames:
			if got.err != nil {
				return
			}
			m, e := transport.DecodeMessage(got.frame)
			if e != nil || m.Type != ceph.SubscribeMessage {
				t.Errorf("expected subscription, got type %d: %v", m.Type, e)
				return
			}
			close(p.controlItems)
		case <-t.Context().Done():
			return
		}
		select {
		case <-p.rejectGate:
		case <-t.Context().Done():
			return
		}
	}
	if early && send(message.Message{Type: ceph.ConfigMessage, Version: 1, CompatVersion: 1, Front: []byte{0}}) != nil {
		return
	}
	for _, m := range []message.Message{
		{Type: ceph.MonMapMessage, Version: 1, Front: clienttest.MonMap(p.release, [16]byte{1})},
		{Type: ceph.MgrMapMessage, Version: 1, Front: clienttest.MgrMap(1, 99, 6800)},
	} {
		if send(m) != nil {
			return
		}
	}
	for {
		select {
		case request := <-p.sends:
			err := send(request.message)
			request.result <- err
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
				t.Error("subscription peer decode", err)
				return
			}
			switch m.Type {
			case ceph.SubscribeMessage:
				d := wire.NewDecoder(m.Front)
				count := d.U32()
				if count > 8 || m.Version != 3 || m.CompatVersion != 1 {
					t.Errorf("subscription count %d version %d/%d", count, m.Version, m.CompatVersion)
					return
				}
				all := make(map[string]uint64)
				var logSub, configSub, digestSub, serviceMapSub logTestSubscription
				for range count {
					name, start, flags := d.String(), d.U64(), d.U8()
					all[name] = start
					if strings.HasPrefix(name, "log-") {
						logSub = logTestSubscription{name: name, start: start, flags: flags}
					}
					if name == "config" {
						configSub = logTestSubscription{name: name, start: start, flags: flags}
					}
					if name == "mgrdigest" {
						digestSub = logTestSubscription{name: name, start: start, flags: flags}
					}
					if name == "servicemap" {
						serviceMapSub = logTestSubscription{name: name, start: start, flags: flags}
					}
				}
				if host := d.String(); host != "" || d.Done() != nil {
					t.Errorf("unexpected subscription host %q or trailing bytes: %v", host, d.Done())
					return
				}
				if p.controlItems != nil && p.rejectGate == nil {
					p.controlItems <- all
				}
				if logSub.name != "" {
					logSub.all = all
					p.subscriptions <- logSub
				}
				if configSub.name != "" {
					configSub.all = all
					p.configSubscriptions <- configSub
				}
				if digestSub.name != "" {
					digestSub.all = all
					p.digestSubscriptions <- digestSub
				}
				if serviceMapSub.name != "" {
					serviceMapSub.all = all
					p.serviceMapSubscriptions <- serviceMapSub
				}
			case ceph.GetConfigMessage:
				p.configs <- m
			case ceph.MonCommandMessage:
				p.commands <- m
				if strings.Contains(string(m.Front), "hold mutation") {
					continue
				}
				e := wire.Encoder{}
				codec.PaxosPrefix(&e, 0)
				e.U32(0)
				e.String("log-side status")
				e.U32(0)
				if send(message.Message{Type: ceph.MonCommandReplyMessage, Version: 1, CompatVersion: 1, Transaction: m.Transaction, Front: e.Data, Data: []byte(`{"logs":true}`)}) != nil {
					return
				}
			default:
				t.Errorf("unexpected subscription peer request type %d", m.Type)
				return
			}
		}
	}
}

func subscriptionFixture(t *testing.T, configure ...func(int, *subscriptionPeer)) (*Client, context.Context, <-chan *subscriptionPeer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	options := mockOptions(t, 20, [16]byte{1})
	options.MaxFrameSize, options.MaxInFlight = 64<<10, 1
	dial := options.DialContext
	peers := make(chan *subscriptionPeer, 16)
	var mu sync.Mutex
	var all []*subscriptionPeer
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if !strings.HasSuffix(endpoint, ":3300") {
			mu.Lock()
			if len(all) > 0 && all[0].managerDials != nil {
				all[0].managerDials <- endpoint
			}
			mu.Unlock()
			return dial(ctx, network, endpoint)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		mu.Lock()
		index := len(all)
		mu.Unlock()
		p := &subscriptionPeer{logTestPeer: &logTestPeer{sends: make(chan logTestSend), subscriptions: make(chan logTestSubscription, 8), commands: make(chan message.Message, 128), done: make(chan struct{}), release: 20}, configs: make(chan message.Message, 8), configSubscriptions: make(chan logTestSubscription, 8), digestSubscriptions: make(chan logTestSubscription, 8), serviceMapSubscriptions: make(chan logTestSubscription, 8)}
		for _, configurePeer := range configure {
			configurePeer(index, p)
		}
		if p.owner != nil && ctx.Value(logTestOwnerKey{}) != p.owner {
			return nil, errors.New("subscription fixture candidate requires its explicit operation context")
		}
		client, server := net.Pipe()
		p.conn = server
		mu.Lock()
		all = append(all, p)
		mu.Unlock()
		peers <- p
		go p.serveSubscriptions(t, index != 0)
		return client, nil
	}
	c, err := Dial(ctx, options)
	if err != nil {
		cancel()
		t.Fatal("admit subscription fixture", err)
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
			case <-time.After(time.Second):
				t.Error("subscription fixture peer did not terminate")
			}
		}
	})
	return c, ctx, peers
}

func nextSubscriptionPeer(t *testing.T, ctx context.Context, peers <-chan *subscriptionPeer) *subscriptionPeer {
	t.Helper()
	select {
	case p := <-peers:
		return p
	case <-ctx.Done():
		t.Fatal("subscription recovery did not dial another MON", ctx.Err())
		return nil
	}
}

func (p *subscriptionPeer) registration(t *testing.T, ctx context.Context, identity string) {
	t.Helper()
	select {
	case sub := <-p.configSubscriptions:
		if sub.name != "config" || sub.start != 0 || sub.flags != 0 || len(sub.all) != 3 || sub.all["monmap"] != 0 || sub.all["mgrmap"] != 0 {
			t.Fatal("config registration lost map subscriptions or continuous semantics", sub)
		}
	case <-ctx.Done():
		t.Fatal("config subscription was not observed", ctx.Err())
	}
	select {
	case m := <-p.configs:
		d := wire.NewDecoder(m.Front)
		if m.Type != ceph.GetConfigMessage || m.Version != 1 || m.CompatVersion != 1 || m.Transaction != 0 || len(m.Middle) != 0 || len(m.Data) != 0 || d.U32() != ceph.EntityTypeClient || d.String() != strings.TrimPrefix(identity, "client.") || d.String() != "" || d.String() != "" || d.Done() != nil {
			t.Fatal("full-map request selected another identity or host/class", m)
		}
	case <-ctx.Done():
		t.Fatal("full config request was not observed", ctx.Err())
	}
}

// Independently assembled MConfig count and raw length-prefixed key/value pairs.
func configTestMessage(pairs ...string) message.Message {
	p := logTestU32(nil, uint32(len(pairs)/2))
	for _, value := range pairs {
		p = logTestString(p, value)
	}
	return message.Message{Type: ceph.ConfigMessage, Version: 1, CompatVersion: 1, Front: p}
}

func configTestTerminal(t *testing.T, ctx context.Context, stream *ConfigStream, want error) {
	t.Helper()
	for range 2 {
		config, err := stream.Next(ctx)
		if config != nil || !errors.Is(err, want) {
			t.Fatal("config terminal was unstable or returned rejected data", config, err, want)
		}
	}
}
