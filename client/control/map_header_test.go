package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestMapMessageHeaderCompatibility(t *testing.T) {
	for _, typ := range []uint16{ceph.MonMapMessage, ceph.MgrMapMessage} {
		for _, header := range []struct {
			name            string
			version, compat uint16
			unsupported     bool
		}{
			{"supported", 1, 1, false},
			{"newer compatible", 2, 1, false},
			{"unsupported compatibility", 2, 2, true},
		} {
			name := "MON/" + header.name
			front := clienttest.MonMap(20, [16]byte{1})
			if typ == ceph.MgrMapMessage {
				name, front = "MGR/"+header.name, clienttest.MgrMap(9, 9999, 6899)
			}
			t.Run(name, func(t *testing.T) {
				msg := message.Message{Sequence: 1, Type: typ, Version: header.version, CompatVersion: header.compat, Front: front}
				var peerTransport bytes.Buffer
				if err := transport.NewWriter(&peerTransport, 0).Write(transport.MessageFrame(msg)); err != nil {
					t.Fatal(err)
				}
				frame, err := transport.NewReader(&peerTransport, 0).Read()
				if err != nil {
					t.Fatal(err)
				}
				msg, err = transport.DecodeMessage(frame)
				if err != nil {
					t.Fatal(err)
				}
				c := &Client{core: &client.Core{Changed: make(chan struct{}), Mon: new(messenger.Session)}}
				beforeMon, beforeMgr := c.core.MonMap, c.core.MgrMap
				accepted, err := c.core.HandleMap(c.core.Mon, msg)
				if header.unsupported {
					if accepted != nil || !errors.Is(err, message.ErrFrame) || !errors.Is(err, wire.ErrVersion) || messenger.RetryableSetupError(err) || !reflect.DeepEqual(c.core.MonMap, beforeMon) || !reflect.DeepEqual(c.core.MgrMap, beforeMgr) {
						t.Fatal("unsupported header updated maps or lost protocol/version provenance", accepted, err, c.core.MonMap, c.core.MgrMap)
					}
					return
				}
				if err != nil || (accepted != nil) != (typ == ceph.MonMapMessage) {
					t.Fatal("compatible map header was rejected", accepted, err)
				}
				if typ == ceph.MonMapMessage && (c.core.FSID != [16]byte{1} || c.core.MonMap.Epoch != 1) || typ == ceph.MgrMapMessage && (c.core.MgrMap.Epoch != 9 || c.core.MgrMap.GlobalID != 9999) {
					t.Fatal("compatible map was not published", c.core.MonMap, c.core.MgrMap)
				}
			})
		}
	}
}

func TestMapHeaderValidationPreservesStaleSourceAndReleasePolicy(t *testing.T) {
	c := &Client{core: &client.Core{Changed: make(chan struct{}), Mon: new(messenger.Session)}}
	for _, typ := range []uint16{ceph.MonMapMessage, ceph.MgrMapMessage} {
		if accepted, err := c.core.HandleMap(new(messenger.Session), message.Message{Type: typ, Version: 2, CompatVersion: 2}); accepted != nil || err != nil {
			t.Fatal("retired monitor's incompatible message was processed", accepted, err)
		}
	}
	_, err := c.core.HandleMap(c.core.Mon, message.Message{Type: ceph.MonMapMessage, Version: 1, CompatVersion: 1, Front: clienttest.MonMap(19, [16]byte{1})})
	if !errors.Is(err, ceph.ErrRelease) || errors.Is(err, message.ErrFrame) || messenger.RetryableSetupError(err) {
		t.Fatal("valid unsupported release lost its policy error", err)
	}
}

// Unlike mockDaemon's normal version-1 sender, this peer preserves the exact
// map headers under test after completing CephX and secure authentication.
func mapHeaderPeer(conn net.Conn, messages []message.Message, sent *atomic.Uint32) error {
	defer cleanuptest.Close(conn)
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	r, w, err := clienttest.Authenticate(conn, clienttest.Peer{Role: 1})
	if err != nil {
		return err
	}
	drained := make(chan error, 1)
	go func() {
		for {
			if _, err := r.Read(); err != nil {
				drained <- err
				return
			}
		}
	}()
	for i, message := range messages {
		message.Sequence, message.Priority = uint64(i+1), 127
		if err := w.Write(transport.MessageFrame(message)); err != nil {
			_ = conn.Close()
			break
		}
		if sent != nil {
			sent.Add(1)
		}
	}
	return <-drained
}

func TestDialAcceptsCompatibleMapHeaders(t *testing.T) {
	for _, version := range []uint16{1, 2} {
		t.Run(map[uint16]string{1: "supported", 2: "newer compatible"}[version], func(t *testing.T) {
			options := mockOptions(t, 20, [16]byte{1})
			dial := options.DialContext
			options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
				if !strings.HasSuffix(endpoint, ":3300") {
					return dial(ctx, network, endpoint)
				}
				client, peer := net.Pipe()
				peertest.Run(t, peer, func() error {
					return mapHeaderPeer(peer, []message.Message{
						{Type: ceph.MgrMapMessage, Version: version, CompatVersion: 1, Front: clienttest.MgrMap(1, 99, 6800)},
						{Type: ceph.MonMapMessage, Version: version, CompatVersion: 1, Front: clienttest.MonMap(20, [16]byte{1})},
					}, nil)
				})
				return client, nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			c, err := Dial(ctx, options)
			if err != nil {
				t.Fatal("compatible map header prevented admission", err)
			}
			defer cleanuptest.Close(c)
			if state := c.Snapshot(); !state.Monitor.Ready || state.Manager.GlobalID != 99 || state.Manager.MapEpoch != 1 {
				t.Fatal("buffered compatible MGR map was not published", state)
			}
			if result, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil || !json.Valid(result.Data) {
				t.Fatal("compatible map did not route the MGR command", err)
			}
		})
	}
}

func TestIncompatibleMapCandidatePreservesAcceptedManagerAndMutation(t *testing.T) {
	for _, badType := range []uint16{ceph.MonMapMessage, ceph.MgrMapMessage} {
		name := "MON"
		if badType == ceph.MgrMapMessage {
			name = "buffered MGR"
		}
		t.Run(name, func(t *testing.T) {
			options := mockOptions(t, 20, [16]byte{1})
			started := make(chan struct{})
			var monitors, mutations atomic.Uint32
			var autonomous, delivered atomic.Uint32
			t.Cleanup(func() {
				if t.Failed() {
					t.Logf("map-header fixture: bad_type=%d owned_attempts=%d blocked_autonomous=%d candidate_maps_delivered=%d", badType, monitors.Load(), autonomous.Load(), delivered.Load())
				}
			})
			options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
				if strings.HasSuffix(endpoint, ":3300") && ctx.Value(monitorAdmissionOwnerContextKey{}) != started {
					autonomous.Add(1)
					return nil, errors.New("map-header fixture requires its explicit owner context")
				}
				client, peer := net.Pipe()
				cfg := clienttest.Peer{Action: clienttest.ControlScript, Role: 1, Release: 20, FSID: [16]byte{1}}
				if strings.HasSuffix(endpoint, ":3300") && monitors.Add(1) > 1 {
					messages := []message.Message{
						{Type: ceph.MgrMapMessage, Version: 1, CompatVersion: 1, Front: clienttest.MgrMap(9, 108, 6809)},
						{Type: ceph.MonMapMessage, Version: 1, CompatVersion: 1, Front: clienttest.MonMap(20, [16]byte{1})},
					}
					for i := range messages {
						if messages[i].Type == badType {
							messages[i].Version, messages[i].CompatVersion = 2, 2
						}
					}
					peertest.Run(t, peer, func() error { return mapHeaderPeer(peer, messages, &delivered) })
					return client, nil
				}
				if strings.HasSuffix(endpoint, ":6800") {
					cfg = clienttest.Peer{Role: 16, ID: 99, Action: clienttest.ControlScript}
					cfg.Command = func(m message.Message) {
						if strings.Contains(string(m.Front), "block mutation") && mutations.Add(1) == 1 {
							close(started)
						}
					}
				}
				clienttest.DaemonUntilDisconnect(t, peer, cfg)
				return client, nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			ctx = context.WithValue(ctx, monitorAdmissionOwnerContextKey{}, started)
			defer cancel()
			c, err := Dial(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(c)
			if err := c.WaitMgrReady(ctx); err != nil {
				t.Fatal(err)
			}
			stopMutation, finished := pendingAdmissionMutation(t, c, ctx, started)
			before := c.Snapshot()
			c.core.Mu.Lock()
			oldMon, oldMgr := c.core.Mon, c.core.Mgr
			c.core.Mu.Unlock()
			if err := c.core.ConnectMonitor(ctx); !errors.Is(err, message.ErrFrame) || !errors.Is(err, wire.ErrVersion) || messenger.RetryableSetupError(err) {
				t.Fatal("incompatible map candidate was admitted or misclassified", err)
			}
			c.core.Mu.Lock()
			preserved := c.core.Mon == oldMon && c.core.MonReady && c.core.Mgr == oldMgr
			c.core.Mu.Unlock()
			after := c.Snapshot()
			if !preserved || !reflect.DeepEqual(after.Monitor, before.Monitor) || !reflect.DeepEqual(after.Manager, before.Manager) || oldMgr.Err() != nil {
				t.Fatal("unsupported map changed the accepted sessions or routing", preserved, before, after, oldMgr.Err())
			}
			select {
			case err := <-finished:
				t.Fatal("unsupported map interrupted an existing mutation", err)
			default:
			}
			if result, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil || !json.Valid(result.Data) {
				t.Fatal("accepted manager was unusable after map rejection", err)
			}
			stopMutation()
			var unknown *messenger.OutcomeUnknownError
			if err := admissionResult(t, ctx, finished); !errors.Is(err, context.Canceled) || !errors.As(err, &unknown) || mutations.Load() != 1 {
				t.Fatal("pending mutation lost cancellation uncertainty or was replayed", err, mutations.Load())
			}
		})
	}
}
