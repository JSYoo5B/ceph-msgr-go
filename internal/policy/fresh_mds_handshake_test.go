package policy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/framelink"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"io"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
)

// All optional policy seams are deliberately enabled. The MDS entry point must
// retain its fixed masks regardless of authentication wrappers or OSD options.
type mixedFreshMDSAuth struct{ ServiceAuth }

func (mixedFreshMDSAuth) mdsMapsMON() bool        { return true }
func (mixedFreshMDSAuth) replicatedPGV8MON() bool { return true }

func TestFreshMDSHandshakeAuthorizerAndFraming(t *testing.T) {
	for _, kind := range []uint16{cephx.AES, cephx.AES256K} {
		for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
			for _, rank := range []int32{0, 3} {
				t.Run(fmt.Sprintf("key%d/mode%d/rank%d", kind, mode, rank), func(t *testing.T) {
					auth, fixture, err := freshMDSAuthorizer(kind, mode)
					if err != nil {
						t.Fatal(err)
					}
					auth.ReplicatedPGV8, auth.ReplicatedPGReplyV8 = true, true
					client, peer := net.Pipe()
					t.Cleanup(func() { _ = client.Close(); _ = peer.Close() })
					cfg := freshMDSPeerDefaults()
					cfg.Rank = uint64(rank)
					cfg.Supported |= monAdmissionFeatures | replicatedPGReplyV8Features | 1<<29 | 1<<49
					cfg.ClientIdent = func(address ceph.Address, _ uint64, _, _, cookie uint64) error {
						if address.Type != 2 || address.Endpoint.Port() != 0 || cookie == 0 {
							return errors.New("invalid fresh client address or cookie")
						}
						return nil
					}
					payload := []byte{1, 2, 3, 4, 5, 6, 7, 8}
					cfg.AfterIdent = func(r *transport.Reader, w *transport.Writer) error {
						f, err := r.Read()
						if err != nil {
							return err
						}
						if f.Tag != transport.Keepalive || len(f.Segments) != 1 || !bytes.Equal(f.Segments[0], payload) {
							return errors.New("fresh connection sent application traffic instead of keepalive")
						}
						return w.Write(transport.Frame{Tag: transport.KeepaliveAck, Segments: f.Segments})
					}
					done := make(chan error, 1)
					go func() { done <- freshMDSPeer(peer, fixture, mode, cfg) }()
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					tr, err := HandshakeFreshMDS(ctx, client, DialOptions{Target: ceph.Address{Type: 2},
						Instance: nil,
						Auth:     mixedFreshMDSAuth{auth},
						Mode:     mode,
						Limit:    4096,
						Timeout:  time.Second}, rank)
					if err != nil || tr == nil {
						t.Fatal("fresh MDS handshake failed", err)
					}
					if tr.GlobalID != 42 || tr.Features != Features {
						t.Fatal("fresh MDS admitted unrelated policy or lost identity", tr.GlobalID, tr.Features)
					}
					cancel() // Setup cancellation must not close the admitted connection.
					if err := framelink.Writer(tr).Write(transport.Frame{Tag: transport.Keepalive, Segments: [][]byte{payload}}); err != nil {
						t.Fatal("admitted connection did not outlive setup context", err)
					}
					f, err := framelink.Reader(tr).Read()
					if err != nil || f.Tag != transport.KeepaliveAck || !bytes.Equal(f.Segments[0], payload) {
						t.Fatal("post-authentication framing failed", err)
					}
					if err := <-done; err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}
}

func TestFreshMDSHandshakeRejectsUnimplementedAdmission(t *testing.T) {
	type testCase struct {
		name string
		rank int32
		edit func(*messengertest.FreshMDSPeerConfig)
		want error
	}
	cases := []testCase{
		{"rank_zero_is_checked", 0, func(c *messengertest.FreshMDSPeerConfig) { c.Rank = 1 }, nil},
		{"rank_mismatch", 1, func(c *messengertest.FreshMDSPeerConfig) { c.Rank = 0 }, nil},
		{"gid_is_not_rank", 0, func(c *messengertest.FreshMDSPeerConfig) { c.Rank = 42 }, nil},
		{"zero_cookie", 0, func(c *messengertest.FreshMDSPeerConfig) { c.Cookie = 0 }, messenger.ErrSessionPolicy},
		{"lossy_server", 0, func(c *messengertest.FreshMDSPeerConfig) { c.Flags = 1 }, messenger.ErrSessionPolicy},
		{"unknown_server_flags", 0, func(c *messengertest.FreshMDSPeerConfig) { c.Flags = 2 }, messenger.ErrSessionPolicy},
		{"mixed_server_flags", 0, func(c *messengertest.FreshMDSPeerConfig) { c.Flags = 3 }, messenger.ErrSessionPolicy},
		{"missing_MSG_ADDR2", 0, func(c *messengertest.FreshMDSPeerConfig) { c.Supported &^= 1 << 59 }, ceph.ErrFeatures},
		{"empty_addresses", 0, func(c *messengertest.FreshMDSPeerConfig) {
			c.Addresses = func(ceph.Address) []ceph.Address { return nil }
		}, transport.ErrAuthentication},
		{"different_address", 0, func(c *messengertest.FreshMDSPeerConfig) {
			c.Addresses = func(a ceph.Address) []ceph.Address {
				a.Endpoint = netip.MustParseAddrPort("192.0.2.99:6800")
				return []ceph.Address{a}
			}
		}, transport.ErrAuthentication},
		{"different_nonce", 0, func(c *messengertest.FreshMDSPeerConfig) {
			c.Addresses = func(a ceph.Address) []ceph.Address { a.Nonce++; return []ceph.Address{a} }
		}, transport.ErrAuthentication},
		{"authorizer_reply_nonce", 0, func(c *messengertest.FreshMDSPeerConfig) { c.BadNonce = true }, cephx.ErrIntegrity},
		{"transcript_signature", 0, func(c *messengertest.FreshMDSPeerConfig) { c.BadSignature = true }, transport.ErrAuthentication},
	}
	for _, role := range []uint8{1, 4, 16} {
		cases = append(cases, testCase{fmt.Sprintf("wrong_role%d", role), 0, func(c *messengertest.FreshMDSPeerConfig) { c.Role = role }, nil})
	}
	for _, feature := range []uint{18, 21, 25, 29, 30, 41, 48, 49, 56, 58} {
		cases = append(cases, testCase{fmt.Sprintf("unsupported_required%d", feature), 0,
			func(c *messengertest.FreshMDSPeerConfig) {
				c.Required |= uint64(1) << feature
				c.Supported |= uint64(1) << feature
			}, ceph.ErrFeatures})
	}
	for _, truncated := range []int{1, 8, 32} {
		cases = append(cases, testCase{fmt.Sprintf("truncated_ident%d", truncated), 0,
			func(c *messengertest.FreshMDSPeerConfig) { c.TruncateIdent = truncated }, message.ErrFrame})
	}
	for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("mode%d/%s", mode, tc.name), func(t *testing.T) {
				auth, fixture, err := freshMDSAuthorizer(cephx.AES256K, mode)
				if err != nil {
					t.Fatal(err)
				}
				client, peer := net.Pipe()
				t.Cleanup(func() { _ = client.Close(); _ = peer.Close() })
				cfg := freshMDSPeerDefaults()
				tc.edit(&cfg)
				done := make(chan error, 1)
				go func() { done <- freshMDSPeer(peer, fixture, mode, cfg) }()
				tr, err := HandshakeFreshMDS(context.Background(), client, DialOptions{Target: ceph.Address{Type: 2},
					Instance: nil,
					Auth:     auth,
					Mode:     mode,
					Limit:    4096,
					Timeout:  time.Second}, tc.rank)
				if tr != nil || err == nil || (tc.want != nil && !errors.Is(err, tc.want)) {
					t.Error("invalid admission returned a transport or wrong failure class", err)
				}
				if cfg.TruncateIdent > 0 && !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Error("complete truncated ident lost decode cause", err)
				}
				if err := <-done; err != nil {
					t.Fatal("peer observed traffic after refusal", err)
				}
			})
		}
	}
}

func TestFreshMDSHandshakeRefusesEveryRecoveryControl(t *testing.T) {
	nativeWait := messengertest.NativeWaitFrame(t)
	for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
		for _, tag := range []transport.Tag{transport.SessionReconnect, transport.SessionReset, transport.SessionRetry, transport.SessionRetryGlobal, transport.SessionReconnectOK, transport.Wait} {
			t.Run(fmt.Sprintf("mode%d/tag%d", mode, tag), func(t *testing.T) {
				auth, fixture, err := freshMDSAuthorizer(cephx.AES256K, mode)
				if err != nil {
					t.Fatal(err)
				}
				client, peer := net.Pipe()
				t.Cleanup(func() { _ = client.Close(); _ = peer.Close() })
				cfg := freshMDSPeerDefaults()
				cfg.IdentTag, cfg.IdentPayload = tag, make([]byte, 8)
				if tag == transport.Wait {
					// The natively assembled WAIT frame; in CRC mode its native
					// bytes are what the peer writes.
					cfg.IdentPayload = nativeWait.Segments[0]
				}
				done := make(chan error, 1)
				go func() { done <- freshMDSPeer(peer, fixture, mode, cfg) }()
				tr, err := HandshakeFreshMDS(context.Background(), client, DialOptions{Target: ceph.Address{Type: 2},
					Instance: nil,
					Auth:     auth,
					Mode:     mode,
					Limit:    4096,
					Timeout:  time.Second}, 0)
				if tr != nil || !errors.Is(err, message.ErrFrame) {
					t.Fatal("recovery control was accepted", err)
				}
				if err := <-done; err != nil {
					t.Fatal("client responded to recovery control", err)
				}
			})
		}
	}
}

func TestFreshMDSHandshakePinsModeAndSecretRequirements(t *testing.T) {
	for _, kind := range []uint16{cephx.AES, cephx.AES256K} {
		for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
			for _, legacy := range []bool{false, true} {
				t.Run(fmt.Sprintf("key%d/mode%d/legacy%t", kind, mode, legacy), func(t *testing.T) {
					auth, fixture, err := freshMDSAuthorizer(kind, mode)
					if err != nil {
						t.Fatal(err)
					}
					client, peer := net.Pipe()
					t.Cleanup(func() { _ = client.Close(); _ = peer.Close() })
					cfg := freshMDSPeerDefaults()
					cfg.LegacyReply = legacy
					if !legacy {
						cfg.Selected = uint32(messenger.SecureMode)
						if mode == messenger.SecureMode {
							cfg.Selected = uint32(messenger.CRCMode)
						}
					}
					done := make(chan error, 1)
					go func() { done <- freshMDSPeer(peer, fixture, mode, cfg) }()
					tr, err := HandshakeFreshMDS(context.Background(), client, DialOptions{Target: ceph.Address{Type: 2},
						Instance: nil,
						Auth:     auth,
						Mode:     mode,
						Limit:    4096,
						Timeout:  time.Second}, 0)
					if tr != nil {
						_ = tr.Conn.Close()
					}
					if legacy && mode == messenger.CRCMode {
						if err != nil || tr == nil {
							t.Fatal("CRC rejected valid secret-free authorizer v1 reply", err)
						}
					} else if legacy {
						if tr != nil || !errors.Is(err, cephx.ErrIntegrity) {
							t.Fatal("secure mode accepted a secret-free authorizer reply", err)
						}
					} else if tr != nil || err == nil || !strings.Contains(err.Error(), "server selected connection mode") {
						t.Fatal("fresh MDS silently changed connection mode", err)
					}
					if err := <-done; err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}
}

func TestFreshMDSEstablishedSessionRefusesRecoveryWithoutApplicationTraffic(t *testing.T) {
	for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
		for _, tag := range []transport.Tag{transport.SessionReconnect, transport.SessionReset, transport.SessionRetry, transport.SessionRetryGlobal, transport.SessionReconnectOK, transport.Wait} {
			t.Run(fmt.Sprintf("mode%d/tag%d", mode, tag), func(t *testing.T) {
				auth, fixture, err := freshMDSAuthorizer(cephx.AES256K, mode)
				if err != nil {
					t.Fatal(err)
				}
				client, peer := net.Pipe()
				t.Cleanup(func() { _ = client.Close(); _ = peer.Close() })
				cfg := freshMDSPeerDefaults()
				cfg.AfterIdent = func(r *transport.Reader, w *transport.Writer) error {
					if err := w.Write(transport.Frame{Tag: tag, Segments: [][]byte{make([]byte, 8)}}); err != nil {
						return err
					}
					return messengertest.FreshMDSNoTraffic(r)
				}
				done := make(chan error, 1)
				go func() { done <- freshMDSPeer(peer, fixture, mode, cfg) }()
				tr, err := HandshakeFreshMDS(context.Background(), client, DialOptions{Target: ceph.Address{Type: 2},
					Instance: nil,
					Auth:     auth,
					Mode:     mode,
					Limit:    4096,
					Timeout:  time.Second}, 0)
				if err != nil {
					t.Fatal(err)
				}
				s := messenger.New(tr, messenger.Config{OnMessage: func(message.Message) error {
					return errors.New("unexpected MDS application message")
				}})
				s.Start()
				select {
				case <-s.Done():
				case <-time.After(time.Second):
					s.Fail(messenger.ErrClosed)
					t.Fatal("established MDS tried to handle recovery")
				}
				s.Wait()
				if !errors.Is(s.Err(), message.ErrFrame) {
					t.Fatal("recovery refusal lost its frame error", s.Err())
				}
				if err := <-done; err != nil {
					t.Fatal("established MDS emitted OPEN or recovery traffic", err)
				}
			})
		}
	}
}

func TestFreshMDSDoesNotChangeOriginalHandshakeLossyPolicy(t *testing.T) {
	for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
		client, peer := net.Pipe()
		fixture := fixtureAuthData()
		if mode == messenger.CRCMode {
			fixture.Secret = nil
		}
		done := make(chan error, 1)
		go func() {
			done <- handshakePeer(peer, fixture, messengertest.PeerConfig{
				Mode: uint32(mode), OfferedMode: uint32(mode), PeerRole: 2, ServerFlags: 0,
				AfterIdent: func(_ net.Conn, r *transport.Reader, _ *transport.Writer) error {
					return messengertest.FreshMDSNoTraffic(r)
				},
			})
		}()
		tr, err := Handshake(context.Background(), client, DialOptions{Target: ceph.Address{Type: 2},
			Role:    2,
			Auth:    fixture,
			Mode:    mode,
			Limit:   4096,
			Timeout: time.Second})
		if tr != nil || !errors.Is(err, messenger.ErrSessionPolicy) {
			t.Fatal("ordinary Handshake admitted stateful ServerIdent", err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}
