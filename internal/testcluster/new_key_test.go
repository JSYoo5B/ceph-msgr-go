package testcluster

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func newKeyTestKey(t *testing.T, fill byte) ceph.Key {
	t.Helper()
	key, err := ceph.ParseKey(base64.StdEncoding.EncodeToString(peertest.EncodedKey(cephx.AES256K, fill)))
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func encodedKey(t *testing.T, key ceph.Key) []byte {
	t.Helper()
	encoded, err := key.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

// lateMon is the key server of a MON that learns the key of entity only after
// it has refused it a number of times.
type lateMon struct {
	entity  ceph.EntityName
	key     ceph.Key
	service mon.ServiceSecret

	busy     bool // refuses every session with -EBUSY
	otherKey bool // knows entity with another key

	// stalled, if not nil, is called at the second attempt, which then gets no
	// answer until the test ends.
	stalled func()
	ended   <-chan struct{}

	mu       sync.Mutex
	refusals int // left; negative refuses forever
	attempts int
	address  string
}

func (m *lateMon) StartSession(_ ceph.EntityName, id uint64) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.attempts++
	if m.stalled != nil && m.attempts == 2 {
		m.stalled()
		m.mu.Unlock()
		<-m.ended
		m.mu.Lock()
	}
	if m.busy {
		return 0, ceph.ErrMonAuthBusy
	}
	return max(id, 1), nil
}

func (m *lateMon) Entity(e ceph.EntityName) (mon.EntitySecrets, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.refusals != 0 {
		m.refusals--
		return mon.EntitySecrets{}, false
	}
	return mon.EntitySecrets{Secret: m.key}, e == m.entity
}
func (m *lateMon) UsedPendingKey(ceph.EntityName)                 {}
func (m *lateMon) ServiceSecret(uint32) (mon.ServiceSecret, bool) { return m.service, true }
func (m *lateMon) ServiceSecretByID(_ uint32, id uint64) (ceph.Key, bool) {
	return m.service.Secret, id == m.service.ID
}
func (m *lateMon) Caps(ceph.EntityName, uint32) (bool, string, bool) { return false, "allow r", true }
func (m *lateMon) Rotating(ceph.EntityName) ([]mon.RotatingSecret, uint64, bool) {
	return nil, 0, false
}

func (m *lateMon) seen() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.attempts
}

// lateCluster answers the commands of the helper and records them.
type lateCluster struct {
	mons     []*lateMon
	key      ceph.Key
	commands []string
	created  string // output of auth get-or-create instead of the key
	failure  error  // of auth get-or-create
}

func (c *lateCluster) MonCommand(_ context.Context, command ceph.Command) (ceph.Result, error) {
	var request struct{ Prefix, Entity string }
	if err := json.Unmarshal(command.JSON, &request); err != nil {
		return ceph.Result{}, err
	}
	c.commands = append(c.commands, request.Prefix)
	switch request.Prefix {
	case "auth get-or-create":
		if c.failure != nil || c.created != "" {
			return ceph.Result{Data: []byte(c.created)}, c.failure
		}
		encoded, err := c.key.MarshalBinary()
		if err != nil {
			return ceph.Result{}, err
		}
		return ceph.Result{Data: fmt.Appendf(nil, `[{"entity":%q,"key":%q}]`, request.Entity, base64.StdEncoding.EncodeToString(encoded))}, nil
	case "mon dump":
		var members []string
		for i, m := range c.mons {
			members = append(members, fmt.Sprintf(`{"name":"m%d","public_addrs":{"addrvec":[{"type":"v2","addr":%q,"nonce":0},{"type":"v1","addr":"127.0.0.1:1","nonce":0}]}}`, i, m.address))
		}
		return ceph.Result{Data: []byte(`{"mons":[` + strings.Join(members, ",") + `]}`)}, nil
	}
	return ceph.Result{}, nil
}

func startLateCluster(t *testing.T, entity ceph.EntityName, mode messenger.ConnectionMode, mons ...*lateMon) *lateCluster {
	t.Helper()
	t.Setenv("CEPH_MSGR_TEST_PROXY", "")
	c := &lateCluster{key: newKeyTestKey(t, 0x11), mons: mons}
	for i, m := range mons {
		m.entity, m.ended = entity, t.Context().Done()
		m.key = c.key
		if m.otherKey {
			m.key = newKeyTestKey(t, 0x12)
		}
		m.service = mon.ServiceSecret{ID: 3, Secret: newKeyTestKey(t, 0x21), TTL: time.Hour}
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		m.address = l.Addr().String()
		e, err := mon.NewEndpoint(mon.EndpointOptions{Rank: uint64(i), ConnectionMode: mode, KeyServer: m,
			Addresses: []ceph.Address{{Type: 2, Endpoint: l.Addr().(*net.TCPAddr).AddrPort()}},
			MonSecret: func() (ceph.Key, bool) { return m.service.Secret, true },
			Authorize: func(context.Context, mon.PeerIdentity) error {
				t.Error("the helper opened a session with the new key")
				return errors.New("no session expected")
			}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = e.Close() })
		if _, err := e.Listen(l); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

func TestCreateKeyWaitsUntilEveryMonAcceptsTheKey(t *testing.T) {
	for _, tc := range []struct {
		entity ceph.EntityName
		mode   messenger.ConnectionMode
	}{
		{ceph.EntityName{Type: ceph.EntityTypeClient, ID: "new"}, messenger.SecureMode},
		{ceph.EntityName{Type: ceph.EntityTypeMgr, ID: "new"}, messenger.CRCMode},
		{ceph.EntityName{Type: ceph.EntityTypeMDS, ID: "new"}, messenger.SecureMode},
		{ceph.EntityName{Type: ceph.EntityTypeOSD, ID: "7"}, messenger.CRCMode},
	} {
		t.Run(tc.entity.String(), func(t *testing.T) {
			// The first MON knows the key at once; the others are late.
			c := startLateCluster(t, tc.entity, tc.mode, &lateMon{}, &lateMon{refusals: 3}, &lateMon{refusals: 1})
			key, err := createKey(t.Context(), c, tc.mode, tc.entity.String(), []string{"mon", "allow r"}, 10*time.Second)
			if err != nil || !bytes.Equal(encodedKey(t, key), encodedKey(t, c.key)) {
				t.Fatal("key of a late MON", err)
			}
			for i, want := range []int{1, 4, 2} {
				if got := c.mons[i].seen(); got != want {
					t.Errorf("MON %d saw %d attempts, want %d", i, got, want)
				}
			}
			if slices.Contains(c.commands, "auth rm") {
				t.Error("an accepted key was removed")
			}
		})
	}
}

func TestCreateKeyFailsWhenAMonKeepsRefusing(t *testing.T) {
	entity := ceph.EntityName{Type: ceph.EntityTypeClient, ID: "new"}
	for name, late := range map[string]*lateMon{
		"unknown entity": {refusals: -1},
		"another key":    {otherKey: true},
	} {
		t.Run(name, func(t *testing.T) {
			c := startLateCluster(t, entity, messenger.SecureMode, &lateMon{}, late)
			_, err := createKey(t.Context(), c, messenger.SecureMode, entity.String(), []string{"mon", "allow r"}, 200*time.Millisecond)
			var refusal *ceph.AuthenticationError
			if !errors.As(err, &refusal) || refusal.Code != cephx.CodeEACCES || !strings.Contains(err.Error(), "mon.m1: no success within") {
				t.Fatal("a key that stays refused", err)
			}
			if late.seen() < 2 {
				t.Error("the refusal was not repeated")
			}
			if c.commands[len(c.commands)-1] != "auth rm" {
				t.Error("the unusable key was left behind", c.commands)
			}
		})
	}
}

func TestWaitKeyRepeatsOnlyTheRefusalOfTheKey(t *testing.T) {
	entity := ceph.EntityName{Type: ceph.EntityTypeClient, ID: "new"}
	t.Run("other refusal", func(t *testing.T) {
		busy := &lateMon{busy: true}
		c := startLateCluster(t, entity, messenger.SecureMode, busy)
		err := waitKey(t.Context(), c, messenger.SecureMode, entity.String(), c.key, time.Minute)
		var refusal *ceph.AuthenticationError
		if !errors.As(err, &refusal) || refusal.Code != cephx.CodeEBUSY || busy.seen() != 1 {
			t.Fatal("busy MON", err, busy.seen())
		}
	})
	t.Run("lost connection", func(t *testing.T) {
		c := startLateCluster(t, entity, messenger.SecureMode)
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		accepted := make(chan int)
		go func() {
			n := 0
			for {
				conn, err := l.Accept()
				if err != nil {
					accepted <- n
					return
				}
				n++
				_ = conn.Close()
			}
		}()
		c.mons = []*lateMon{{address: l.Addr().String()}}
		err = waitKey(t.Context(), c, messenger.SecureMode, entity.String(), c.key, time.Minute)
		_ = l.Close()
		var refusal *ceph.AuthenticationError
		if n := <-accepted; err == nil || errors.As(err, &refusal) || n != 1 {
			t.Fatal("closed connection", err, n)
		}
	})
	t.Run("canceled", func(t *testing.T) {
		c := startLateCluster(t, entity, messenger.SecureMode, &lateMon{refusals: -1})
		ctx, cancel := context.WithCancel(t.Context())
		defer time.AfterFunc(100*time.Millisecond, cancel).Stop()
		if err := waitKey(ctx, c, messenger.SecureMode, entity.String(), c.key, time.Minute); !errors.Is(err, context.Canceled) {
			t.Fatal("canceled wait", err)
		}
	})
}

func TestWaitKeyEndsARetryAtTheLimit(t *testing.T) {
	entity := ceph.EntityName{Type: ceph.EntityTypeClient, ID: "new"}
	t.Run("before the next attempt", func(t *testing.T) {
		// Keep the first refusal independent of TCP scheduling. Real
		// handshakes exercise the same retry loop in the stalled cases below.
		synctest.Test(t, func(t *testing.T) {
			refusal := &ceph.AuthenticationError{Method: ceph.AuthMethodCephX, Code: cephx.CodeEACCES}
			attempts := 0
			const limit = authPause / 2
			start := time.Now()
			err := waitKeyAt(t.Context(), limit, func(context.Context) error {
				attempts++
				if attempts > 1 {
					return nil
				}
				return refusal
			})
			if elapsed := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, refusal) || attempts != 1 || elapsed != limit {
				t.Fatalf("after %v and %d attempts, want deadline and first refusal at %v: %v", elapsed, attempts, limit, err)
			}
		})
	})
	for _, canceled := range []bool{false, true} {
		t.Run(fmt.Sprintf("during an attempt, canceled=%t", canceled), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			late, limit, want := &lateMon{refusals: 1, stalled: func() {}}, time.Second, context.DeadlineExceeded
			if canceled {
				late.stalled, limit, want = cancel, time.Minute, context.Canceled
			}
			c := startLateCluster(t, entity, messenger.SecureMode, late)
			started := time.Now()
			err := waitKey(ctx, c, messenger.SecureMode, entity.String(), c.key, limit)
			var refusal *ceph.AuthenticationError
			if !errors.Is(err, want) || !errors.As(err, &refusal) || late.seen() != 2 {
				t.Error("stalled retry", err, late.seen())
			}
			// One handshake may take ten seconds by itself.
			if elapsed := time.Since(started); elapsed > 5*time.Second {
				t.Error("the wait outlived its limit", elapsed)
			}
		})
	}
}

func TestCreateKeyRemovesAKeyThatItCannotRead(t *testing.T) {
	for name, output := range map[string]string{
		"object instead of array": `{"key":"x"}`,
		"no JSON":                 `x`,
		"no entry":                `[]`,
		"another entity":          `[{"entity":"client.other","key":"x"}]`,
		"no key":                  `[{"entity":"client.new","key":"x"}]`,
	} {
		t.Run(name, func(t *testing.T) {
			c := &lateCluster{created: output}
			if _, err := CreateKey(t.Context(), c, messenger.SecureMode, "client.new", "mon", "allow r"); err == nil {
				t.Fatal("malformed output accepted")
			}
			if !slices.Equal(c.commands, []string{"auth get-or-create", "auth rm"}) {
				t.Error("commands", c.commands)
			}
		})
	}
}

func TestCreateKeyRemovesNothingWithoutAConfirmedCommand(t *testing.T) {
	for name, failure := range map[string]error{
		"refused": &ceph.CommandError{Code: -22},
		"unknown": &messenger.OutcomeUnknownError{Cause: net.ErrClosed},
	} {
		t.Run(name, func(t *testing.T) {
			c := &lateCluster{failure: failure}
			if _, err := CreateKey(t.Context(), c, messenger.SecureMode, "client.new", "mon", "allow r"); !errors.Is(err, failure) {
				t.Fatal("command failure", err)
			}
			if !slices.Equal(c.commands, []string{"auth get-or-create"}) {
				t.Error("commands", c.commands)
			}
		})
	}
}

// capsMonitor answers `auth get` with each output in turn and repeats the last.
// Without one it answers only when the caller gives up.
type capsMonitor struct{ outputs []string }

func (m *capsMonitor) MonCommand(ctx context.Context, _ ceph.Command) (ceph.Result, error) {
	if len(m.outputs) == 0 {
		<-ctx.Done()
		return ceph.Result{}, ctx.Err()
	}
	output := m.outputs[0]
	if output == "stall" {
		m.outputs = nil
		return m.MonCommand(ctx, ceph.Command{})
	}
	if len(m.outputs) > 1 {
		m.outputs = m.outputs[1:]
	}
	return ceph.Result{Data: []byte(output)}, nil
}

func TestWaitCapsWaitsForTheNewCapabilities(t *testing.T) {
	const before, after = `[{"caps":{"mon":"allow r"}}]`, `[{"caps":{"mon":"allow rw"}}]`
	want := map[string]string{"mon": "allow rw"}
	if err := WaitCaps(t.Context(), &capsMonitor{outputs: []string{before, before, after}}, "client.new", want); err != nil {
		t.Fatal("late capabilities", err)
	}
	for name, outputs := range map[string][]string{"never changed": {before}, "command without an answer": {before, "stall"}} {
		t.Run(name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer stop()
			err := WaitCaps(ctx, &capsMonitor{outputs: outputs}, "client.new", want)
			if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "are map[mon:allow r]") {
				t.Fatal("old capabilities at the limit", err)
			}
		})
	}
	for _, output := range []string{`[]`, `{}`} {
		if err := WaitCaps(t.Context(), &capsMonitor{outputs: []string{output}}, "client.new", want); err == nil {
			t.Fatal("malformed output accepted", output)
		}
	}
}
