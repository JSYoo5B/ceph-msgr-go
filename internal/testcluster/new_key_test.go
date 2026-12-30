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

	mu       sync.Mutex
	refusals int // left; negative refuses forever
	attempts int
	address  string
}

func (m *lateMon) StartSession(_ ceph.EntityName, id uint64) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.attempts++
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
}

func (c *lateCluster) MonCommand(_ context.Context, command ceph.Command) (ceph.Result, error) {
	var request struct{ Prefix, Entity string }
	if err := json.Unmarshal(command.JSON, &request); err != nil {
		return ceph.Result{}, err
	}
	c.commands = append(c.commands, request.Prefix)
	switch request.Prefix {
	case "auth get-or-create":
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
		m.entity = entity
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
			if !errors.As(err, &refusal) || refusal.Code != cephx.CodeEACCES || !strings.Contains(err.Error(), "mon.m1 still refuses") {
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
