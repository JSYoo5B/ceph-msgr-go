package control

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestPublicAuthenticationPlaintextCauses(t *testing.T) {
	for _, test := range []struct {
		name  string
		role  uint8
		tag   transport.Tag
		field string
	}{
		{"mon-ticket-version", 1, transport.AuthDone, "ticket-version"},
		{"mon-ticket-key", 1, transport.AuthDone, "ticket-key"},
		{"mon-ticket-validity", 1, transport.AuthDone, "ticket-validity"},
		{"mon-ticket-blob-version", 1, transport.AuthDone, "ticket-blob-version"},
		{"mgr-challenge-version", 16, transport.AuthReplyMore, "challenge-version"},
		{"mgr-authorizer-version", 16, transport.AuthDone, "authorizer-version"},
		{"mgr-authorizer-nonce", 16, transport.AuthDone, "authorizer-nonce"},
		{"mgr-wrong-nonce", 16, transport.AuthDone, "wrong-nonce"},
		{"mgr-valid", 16, transport.AuthDone, "valid"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			options := mockOptions(t, 20, [16]byte{1})
			var monDials, mgrDials, monCommands, mgrCommands, mutations atomic.Uint32
			var peers sync.WaitGroup
			key, _ := clienttest.CredentialKey(t)
			fixtureErrors := make(chan error, 1)
			var c *Client
			t.Cleanup(func() {
				cancel()
				if c != nil {
					_ = c.Close()
				}
				peers.Wait()
			})
			options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				cfg := clienttest.Peer{FSID: [16]byte{1}, Release: 20, Role: 1}
				dials, commands := &monDials, &monCommands
				if strings.HasSuffix(endpoint, ":6800") {
					cfg = clienttest.Peer{Role: 16, ID: 99}
					dials, commands = &mgrDials, &mgrCommands
				}
				if dials.Add(1) != 1 {
					return nil, errors.New("unexpected authentication retry")
				}
				cfg.Command = func(message.Message) { commands.Add(1) }
				if cfg.Role == test.role {
					cfg.Payload = func(tag transport.Tag, payload []byte) []byte {
						if tag != test.tag {
							return payload
						}
						mutations.Add(1)
						changed, err := authenticationPlaintextPayload(key, test.field, tag, payload)
						if err != nil {
							select {
							case fixtureErrors <- err:
							default:
							}
							return payload
						}
						return changed
					}
				}
				client, peer := net.Pipe()
				peers.Add(1)
				go func() { defer peers.Done(); peertest.Check(t, clienttest.Daemon(peer, cfg)) }()
				return client, nil
			}
			var err error
			c, err = Dial(ctx, options)
			if test.role == 1 {
				if c != nil {
					t.Fatal("malformed MON authentication returned a client")
				}
			} else {
				if err != nil {
					t.Fatal("healthy primary bootstrap failed", err)
				}
				before := c.core.SnapshotAuth()
				result, callErr := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"pg stat"}`)})
				err = callErr
				if !reflect.DeepEqual(c.core.SnapshotAuth(), before) {
					t.Fatal("MGR setup changed primary identity or tickets")
				}
				if test.field == "valid" && (err != nil || result.Code != 0 || !bytes.Equal(result.Data, []byte(`{"ok":true}`))) {
					t.Fatal("valid resealed authorizer reply did not complete command", result.Code, err)
				}
				if test.field != "valid" && (mgrCommands.Load() != 0 || len(result.Data) != 0) {
					t.Fatal("rejected MGR setup submitted an application command")
				}
				if monCommands.Load() != 0 {
					t.Fatal("MGR setup transmitted a MON command")
				}
				if _, primaryErr := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); primaryErr != nil {
					t.Fatal("MGR refusal damaged healthy primary", primaryErr)
				}
			}
			select {
			case fixtureErr := <-fixtureErrors:
				t.Fatal("payload mutation failed", fixtureErr)
			default:
			}
			var unknown *messenger.OutcomeUnknownError
			if errors.As(err, &unknown) {
				t.Fatal("pre-command authentication refusal became an unknown outcome", err)
			}
			if test.field == "wrong-nonce" {
				if !errors.Is(err, cephx.ErrIntegrity) || errors.Is(err, message.ErrFrame) || errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatal("complete wrong nonce lost genuine integrity classification", err)
				}
			} else if test.field != "valid" {
				if !errors.Is(err, io.ErrUnexpectedEOF) || !errors.Is(err, message.ErrFrame) || errors.Is(err, cephx.ErrIntegrity) || errors.Is(err, cephx.ErrTicket) || errors.Is(err, wire.ErrVersion) || messenger.RetryableSetupError(err) {
					t.Error("complete cryptographically valid frame lost plaintext decode cause", err)
				}
			}
			if monDials.Load() != 1 || mutations.Load() != 1 {
				t.Fatal("authentication failed to run once without retry", monDials.Load(), mutations.Load())
			}
			if test.role == 1 && (mgrDials.Load() != 0 || monCommands.Load() != 0 || mgrCommands.Load() != 0) {
				t.Fatal("MON refusal admitted a daemon command or MGR connection")
			}
			if test.role == 16 && mgrDials.Load() != 1 {
				t.Fatal("MGR authentication was retried", mgrDials.Load())
			}
			if test.field == "valid" && mgrCommands.Load() != 1 {
				t.Fatal("valid MGR command was not transmitted exactly once", mgrCommands.Load())
			}
		})
	}
}

// Rewrite a complete peer frame while preserving every outer length and the
// CephX envelope/integrity. This fixture uses the existing synthetic peer; it
// is a public error-propagation regression, not a real-Ceph protocol oracle.
func authenticationPlaintextPayload(key ceph.Key, field string, tag transport.Tag, payload []byte) ([]byte, error) {
	d := wire.NewDecoder(payload)
	var globalID uint64
	var mode uint32
	if tag == transport.AuthDone {
		globalID, mode = d.U64(), d.U32()
	}
	inner := d.Bytes()
	if err := d.Done(); err != nil {
		return nil, err
	}
	if strings.HasPrefix(field, "ticket-") {
		p := wire.NewDecoder(inner)
		method, status := p.U16(), p.U32()
		version, count, service, keyVersion := p.U8(), p.U32(), p.U32(), p.U8()
		ciphertext := p.Bytes()
		encrypted, blob := p.Bool(), p.Bytes()
		connection, extra := p.Bytes(), p.Bytes()
		if err := p.Done(); err != nil {
			return nil, err
		}
		if count != 1 || service != ceph.EntityTypeAuth || encrypted {
			return nil, errors.New("unexpected synthetic MON ticket structure")
		}
		plain, err := cephx.FromKey(key).Open(4, ciphertext)
		if err != nil {
			return nil, err
		}
		switch field {
		case "ticket-version":
			plain = nil
		case "ticket-key":
			plain = plain[:1]
		case "ticket-validity":
			plain = plain[:len(plain)-8]
		case "ticket-blob-version":
			blob = nil
		}
		ciphertext, err = cephx.FromKey(key).Seal(4, plain)
		if err != nil {
			return nil, err
		}
		e := wire.Encoder{}
		e.U16(method)
		e.U32(status)
		e.U8(version)
		e.U32(count)
		e.U32(service)
		e.U8(keyVersion)
		e.Bytes(ciphertext)
		e.U8(0)
		e.Bytes(blob)
		e.Bytes(connection)
		e.Bytes(extra)
		inner = e.Data
	} else {
		ciphertext := inner
		if tag == transport.AuthDone {
			p := wire.NewDecoder(inner)
			ciphertext = p.Bytes()
			if err := p.Done(); err != nil {
				return nil, err
			}
		}
		usage := uint32(0x12)
		if tag == transport.AuthReplyMore {
			usage = 0x11
		}
		plain, err := cephx.FromKey(key).Open(usage, ciphertext)
		if err != nil {
			return nil, err
		}
		switch field {
		case "challenge-version", "authorizer-version":
			plain = nil
		case "authorizer-nonce":
			plain = plain[:1]
		case "wrong-nonce":
			binary.LittleEndian.PutUint64(plain[1:9], binary.LittleEndian.Uint64(plain[1:9])+1)
		}
		ciphertext, err = cephx.FromKey(key).Seal(usage, plain)
		if err != nil {
			return nil, err
		}
		inner = ciphertext
		if tag == transport.AuthDone {
			e := wire.Encoder{}
			e.Bytes(ciphertext)
			inner = e.Data
		}
	}
	e := wire.Encoder{}
	if tag == transport.AuthDone {
		e.U64(globalID)
		e.U32(mode)
	}
	e.Bytes(inner)
	return e.Data, nil
}
