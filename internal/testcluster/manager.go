package testcluster

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ManagerKey creates a scoped fixture principal. Run the returned cleanup
// after closing the daemon and before closing admin.
func ManagerKey(t testing.TB, ctx context.Context, admin MonCommander, mode messenger.ConnectionMode, entity string) (ceph.Key, func()) {
	t.Helper()
	key, err := CreateKey(ctx, admin, mode, entity, "mon", "allow profile mgr", "osd", "allow *", "mds", "allow *")
	if err != nil {
		t.Fatal("scoped MGR credential", entity, err)
	}
	return key, func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := monCommand(cleanup, admin, map[string]any{"prefix": "auth rm", "entity": entity}); err != nil {
			t.Error("remove scoped MGR credential", entity, err)
		}
	}
}

// ManagerHost records the local address of a daemon's latest MON dial.
type ManagerHost struct {
	mu   sync.Mutex
	addr netip.Addr
}

// Capture wraps dial before the daemon connects to MON.
func (h *ManagerHost) Capture(dial func(context.Context, string, string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := dial(ctx, network, endpoint)
		if err == nil {
			if tcp, ok := conn.LocalAddr().(*net.TCPAddr); ok {
				h.mu.Lock()
				h.addr = tcp.AddrPort().Addr().Unmap()
				h.mu.Unlock()
			}
		}
		return conn, err
	}
}

// Advertise combines the observed host, the listener's port and a fresh nonce.
func (h *ManagerHost) Advertise(t testing.TB, l net.Listener) ceph.Address {
	t.Helper()
	h.mu.Lock()
	host := h.addr
	h.mu.Unlock()
	if !host.IsValid() {
		t.Fatal("no local MON connection address")
	}
	var nonce [4]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	return ceph.Address{Type: ceph.AddressMsgr2, Nonce: binary.LittleEndian.Uint32(nonce[:])&0x7fffffff | 1, Endpoint: netip.AddrPortFrom(host, l.Addr().(*net.TCPAddr).AddrPort().Port())}
}

// StockManagers tracks which stock daemons still need a restart.
// Names lists the active daemon first, followed by the stock standbys.
type StockManagers struct {
	Names   []string
	Stopped map[string]bool
}

// StopManager records a stock MGR for cleanup and requests its stop.
// The fixture can act on a published request after the caller stops waiting.
func StopManager(ctx context.Context, dir, name string, stopped map[string]bool) error {
	stopped[name] = true
	return ControlDaemon(ctx, dir, "stop", "mgr", name)
}

// Stop stops every stock daemon and fails the active last. Arrange Restart
// before calling Stop so a partial stop is also cleaned up.
func (m *StockManagers) Stop(t testing.TB, ctx context.Context, dir string, admin MonCommander) {
	t.Helper()
	m.Stopped = make(map[string]bool)
	for _, name := range m.Names {
		if err := StopManager(ctx, dir, name, m.Stopped); err != nil {
			t.Fatal("stop stock MGR", name, err)
		}
	}
	for i := range m.Names {
		name := m.Names[(i+1)%len(m.Names)]
		if _, err := monCommand(ctx, admin, map[string]any{"prefix": "mgr fail", "who": name}); err != nil {
			t.Fatal("fail stock MGR", name, err)
		}
	}
}

// Restart tries each outstanding restart independently, once per stop.
func (m *StockManagers) Restart(t testing.TB, dir string) {
	t.Helper()
	for _, name := range m.Names {
		if !m.Stopped[name] {
			continue
		}
		delete(m.Stopped, name)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		err := ControlDaemon(ctx, dir, "start", "mgr", name)
		cancel()
		if err != nil {
			t.Error("restart stock MGR", name, err)
		}
	}
}
