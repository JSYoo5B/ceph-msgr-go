package osd

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func TestOSDCachePoolPublicTransportAndUnknownMutation(t *testing.T) {
	for _, profile := range []control.OSDProfile{control.OSDProfileObjectHash, control.OSDProfileReplicatedPG, control.OSDProfileReplicatedPGReplyV8, control.OSDProfileReplicatedPGRequestV9ReplyV8} {
		t.Run(profileName(profile), func(t *testing.T) {
			options := controltest.Options(t, 20, [16]byte{1})
			options.EnableOSD, options.EnableOSDCachePools, options.OSDProfile = true, true, profile
			var monDials, osdDials atomic.Int32
			peers := make(chan *osdTestPeer, 1)
			options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
				client, server := net.Pipe()
				if endpoint == "192.0.2.1:6800" {
					clienttest.DaemonUntilDisconnect(t, server, clienttest.Peer{Role: 16, ID: 99})
					return client, nil
				}
				if endpoint != "192.0.2.1:6804" {
					services := uint32(ceph.EntityTypeAuth | ceph.EntityTypeMgr)
					primary := monDials.Add(1) == 1
					if primary {
						services |= ceph.EntityTypeOSD
					}
					cfg := clienttest.Peer{Role: 1, Services: services, Payload: func(tag transport.Tag, p []byte) []byte {
						mask := osdproto.FeatureCachePool
						if profile.ReplicatedPG() {
							mask |= 1 << 30
						}
						return clienttest.TransportFeatures(tag, p, mask)
					}}
					if primary {
						cfg.Release, cfg.FSID = 20, [16]byte{1}
						clienttest.DaemonUntilDisconnect(t, server, cfg)
					} else {
						// A private MON explicitly requests its map. The general
						// command mock would misclassify MGetMap as a command.
						peertest.Run(t, server, func() error {
							defer cleanuptest.Close(server)
							r, w, err := clienttest.Authenticate(server, cfg)
							if err != nil {
								return err
							}
							for {
								frame, err := r.Read()
								if err != nil {
									return err
								}
								if frame.Tag != transport.Message {
									continue
								}
								msg, err := transport.DecodeMessage(frame)
								if err != nil {
									return err
								}
								if msg.Type != mon.GetMonMap().Type {
									continue
								}
								mapReply := message.Message{Type: ceph.MonMapMessage, Version: 1, Priority: 127, Sequence: 1, Front: clienttest.MonMap(20, [16]byte{1})}
								if err := w.Write(transport.MessageFrame(mapReply)); err != nil {
									return err
								}
							}
						})
					}
					return client, nil
				}
				// Each OSD session identifies as the ID the test opened it with.
				osdID := osdDials.Add(1) - 1
				peer := &osdTestPeer{conn: server, requests: make(chan message.Message, 8), done: make(chan struct{})}
				peers <- peer
				peertest.Run(t, server, func() error {
					defer close(peer.done)
					defer cleanuptest.Close(server)
					r, w, err := clienttest.Authenticate(server, clienttest.Peer{Role: 4, ID: uint64(osdID), Payload: func(tag transport.Tag, p []byte) []byte {
						mask := osdproto.FeatureCachePool
						if profile.ReplicatedPG() {
							mask |= 1<<8 | 1<<9 | 1<<21 | 1<<30 | 1<<56 | 1<<57
						}
						if profile.ReplyV8() {
							mask |= 1 << 58
						}
						if profile.RequestV9() {
							mask |= 1 << 49
						}
						return clienttest.TransportFeatures(tag, p, mask)
					}})
					if err != nil {
						return err
					}
					peer.writer = w
					for {
						frame, err := r.Read()
						if err != nil {
							return err
						}
						if frame.Tag != transport.Message {
							continue
						}
						m, err := transport.DecodeMessage(frame)
						if err != nil {
							return err
						}
						peer.requests <- m
					}
				})
				return client, nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c, err := control.Dial(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(c)
			// The same opted-in requirement applies to the independent named MON path.
			core := client.Of(c)
			core.Mu.Lock()
			fsid := core.FSID
			var addresses []ceph.Address
			for _, member := range core.MonMap.Members {
				if member.Name == "a" {
					addresses = append(addresses, member.Addresses...)
				}
			}
			core.Mu.Unlock()
			if len(addresses) == 0 {
				t.Fatal("MonMap names no mon.a")
			}
			private, err := core.OpenPrivateMonitor(ctx, "a", fsid, addresses[0], nil)
			if err != nil {
				t.Fatal("private MON lost cache-pool capability", err)
			}
			private.Fail(messenger.ErrClosed)
			private.Wait()
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer := <-peers
			request := Request{IgnoreCache: true, MapEpoch: 5, Object: Object{Pool: 1, Name: "object"}, Operations: []Operation{{Code: Read, Length: 1}}}
			if profile.ReplicatedPG() {
				request.Placement = &Placement{PG: PG{Pool: 1}, Primary: 0}
			}
			type result struct {
				reply Reply
				err   error
			}
			done := make(chan result, 1)
			go func() { r, err := o.Request(ctx, request); done <- result{r, err} }()
			sent := peer.next(t)
			offset := 8
			if profile.ReplicatedPG() {
				offset = 32
			}
			if binary.LittleEndian.Uint32(sent.Front[offset:])&uint32(osdproto.FlagIgnoreCache) == 0 {
				t.Fatal("public IgnoreCache flag was not transmitted")
			}
			if profile == control.OSDProfileObjectHash {
				peer.reply(t, sent)
			} else {
				backoffProfileReadReply(t, peer, profile, request, sent)
			}
			select {
			case got := <-done:
				if got.err != nil || got.reply.Code != 0 || len(got.reply.Operations) != 1 || string(got.reply.Operations[0].Data) != string([]byte{42}) {
					t.Fatal("raw reply changed", got.reply, got.err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			request.Operations = []Operation{{Code: WriteFull, Length: 2, Data: []byte{0, 255}}}
			go func() { r, err := o.Request(ctx, request); done <- result{r, err} }()
			mutation := peer.next(t)
			_ = peer.conn.Close()
			select {
			case got := <-done:
				var unknown *messenger.OutcomeUnknownError
				if !errors.As(got.err, &unknown) || got.reply.Submission.Transaction != mutation.Transaction || mutation.Transaction == sent.Transaction || osdDials.Load() != 1 {
					t.Fatal("uncertain cache-bypass mutation lost identity or retried", got.reply.Submission, got.err, osdDials.Load())
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			// A sent cache flush whose connection is lost stays unknown with
			// its identity and is neither redialed nor resent.
			// A distinct OSD ID opens a fresh session; the lost one is not reused.
			o, err = Open(ctx, c, Target{ID: 1, Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer = <-peers
			flush := request
			flush.IgnoreOverlay, flush.Operations = true, []Operation{{Code: CacheFlush}}
			if profile.ReplicatedPG() {
				flush.Placement = &Placement{PG: PG{Pool: 1}, Primary: 1}
			}
			go func() { r, err := o.Request(ctx, flush); done <- result{r, err} }()
			cached := peer.next(t)
			if flags := uint64(binary.LittleEndian.Uint32(cached.Front[offset:])); flags&(osdproto.FlagIgnoreCache|osdproto.FlagIgnoreOverlay|osdproto.FlagRead) != osdproto.FlagIgnoreCache|osdproto.FlagIgnoreOverlay|osdproto.FlagRead || flags&(osdproto.FlagWrite|osdproto.FlagSkipRWLocks) != 0 {
				t.Fatalf("cache flush request flags %#x", flags)
			}
			_ = peer.conn.Close()
			select {
			case got := <-done:
				var unknown *messenger.OutcomeUnknownError
				if !errors.As(got.err, &unknown) || got.reply.Submission.Transaction != cached.Transaction || cached.Transaction == mutation.Transaction || osdDials.Load() != 2 {
					t.Fatal("uncertain cache flush lost identity or retried", got.reply.Submission, got.err, osdDials.Load())
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case extra := <-peer.requests:
				t.Fatal("cache flush was resent", extra.Transaction)
			default:
			}
		})
	}
}
