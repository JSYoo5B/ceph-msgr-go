package mgr

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

var _ func(presence.Manager[ManagerMessage], context.Context, presence.ManagerOpen) error = presence.Manager[ManagerMessage].SendOpen

func refuseOSDRequests(t *testing.T, p *presence.Peer) {
	t.Helper()
	ctx := daemontest.Bounded(t)
	for _, err := range []error{p.Scrub(ctx, cephosd.OSDScrub2{}), p.ForceRecovery(ctx, cephosd.OSDForceRecovery{})} {
		if !errors.Is(err, messenger.ErrNotSent) || !errors.Is(err, presence.ErrPeerType) {
			t.Fatal("wrong peer", err)
		}
	}
}

func TestMgrListenerAdmitsEachDaemonPeerTypeByItsTicket(t *testing.T) {
	for _, tc := range []struct {
		name            string
		kind            uint32
		supported, mask uint64
		refusal         string
	}{
		{"mds", ceph.EntityTypeMDS, 0, policy.MgrMDSPeerFeatures, ""},
		{"mgr", ceph.EntityTypeMgr, 0, policy.MgrMgrPeerFeatures, ""},
		{"client", ceph.EntityTypeClient, 0, policy.MgrClientPeerFeatures, ""},
		{"mds-old", ceph.EntityTypeMDS, policy.Features, 0, "peer lacks 0x0000000000200000"},
		{"mon-old", ceph.EntityTypeMon, policy.Features, 0, "peer lacks 0x0000000000000201"},
		{"mon-named", ceph.EntityTypeMon, 0, 0, "identity"},
		{"osd-old", ceph.EntityTypeOSD, policy.MgrOSDPeerFeatures &^ (1 << ceph.FeatureServerMimic), 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
			ctx := daemontest.Bounded(t)
			c := daemontest.OSDPeerConfig{PeerType: uint8(tc.kind), Supported: tc.supported, Required: messenger.RequiredFeatures}
			if tc.kind == ceph.EntityTypeOSD {
				c.PeerType = 0
			}
			dial, err := f.osd(t, c)
			if err == nil {
				defer func() { _ = dial.Conn.Close() }()
			}
			if tc.refusal != "" {
				if err == nil {
					t.Fatal("unexpected admission")
				}
				r, err := f.listener.WaitRefusal(ctx, 0)
				if err != nil || r.Err == nil {
					t.Fatal(r, err)
				}
				if tc.refusal == "identity" {
					if !errors.Is(r.Err, messenger.ErrPeerIdentity) {
						t.Fatal(r)
					}
				} else if !strings.Contains(r.Err.Error(), tc.refusal) {
					t.Fatal(r)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			p, err := f.listener.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			id := p.Identity()
			if id.EntityType != tc.kind {
				t.Fatal(id)
			}
			if tc.kind == ceph.EntityTypeOSD {
				err = p.ForceRecovery(ctx, cephosd.OSDForceRecovery{})
				if !errors.Is(err, messenger.ErrNotSent) || !errors.Is(err, ceph.ErrFeatures) {
					t.Fatal(err)
				}
				return
			}
			if id.Features != tc.mask {
				t.Fatal(id)
			}
			refuseOSDRequests(t, p)
		})
	}
}

func TestMgrListenerMonRankIsReportedSeparately(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	ctx := daemontest.Bounded(t)
	auth, err := cephx.NewMonMgrAuthorizer(6, f.ring, cephx.AuthorizerTicket{Caps: "allow *", TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	instance, err := messenger.NewInstance()
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("tcp", f.listener.State().Bound.String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_, err = policy.HandshakeMonMgrc(ctx, conn, policy.DialOptions{Target: f.address, Instance: instance, PeerID: policy.PeerID(f.daemon.Identity().GlobalID), Auth: policy.MonRoleAuth(auth, 2), Mode: messenger.SecureMode, Limit: 1 << 20, Timeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	p, err := f.listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	id := p.Identity()
	if id.Entity != "mon." || id.EntityType != ceph.EntityTypeMon || id.GlobalID != 0 || id.PeerID != 2 || id.PeerFlags != 0 || id.PeerCookie == 0 || id.Features != policy.MgrMonPeerFeatures {
		t.Fatal(id)
	}
	refuseOSDRequests(t, p)
}

func standbyPair(t *testing.T, limit int) (ManagerSession, *presence.Peer) {
	t.Helper()
	ctx := daemontest.Bounded(t)
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	mon := daemontest.NewFakeMon(t)
	mon.Gids = []uint64{777}
	mon.ExtraTickets = func(key cephx.Key, encoded []byte, ttl time.Duration) ([]byte, error) {
		ticket, err := daemontest.PeerTicketInfo(key, encoded, ceph.EntityTypeMgr, "x", 777)
		if err != nil {
			return nil, err
		}
		extra, err := clienttest.ServiceTickets(key, encoded, cephx.MgrDaemonServices&^ceph.EntityTypeMgr, ttl)
		if err != nil {
			return nil, err
		}
		mgrTicket, err := clienttest.TicketWithBlob(key, encoded, ceph.EntityTypeMgr, ttl, 6, ticket)
		if err != nil {
			return nil, err
		}
		extra[1]++
		return append(extra, mgrTicket[5:]...), nil
	}
	o := mgrOptions(mon)
	o.MaxFrameSize, o.MaxInboundBytes = uint32(limit), limit
	dial := o.DialContext
	o.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr == f.address.Endpoint.String() {
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		}
		return dial(ctx, network, addr)
	}
	d, err := Dial(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	s, err := d.DialManager(ctx, presence.ManagerDial{GlobalID: f.daemon.Identity().GlobalID, Addresses: []ceph.Address{f.address}})
	if err != nil {
		t.Fatal(err)
	}
	p, err := f.listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return s, p
}

func TestMgrStandbyOverflow(t *testing.T) {
	ctx := daemontest.Bounded(t)
	const limit = 8192
	s, p := standbyPair(t, limit)
	// Each configure costs at least 256 bytes in the queue.
	for range limit/256 + 1 {
		if err := p.Configure(ctx, cephmgr.MgrConfigureData{StatsPeriod: 2}); err != nil {
			break
		}
	}
	select {
	case <-s.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := s.Err(); !errors.Is(err, ErrInboundOverflow) || !errors.Is(err, messenger.ErrLimitExceeded) {
		t.Fatal(err)
	}
	if m, err := s.Next(ctx); err != nil || m.Configure == nil {
		t.Fatal(m, err)
	}
}

func TestMgrStandbySessionToAGoActiveManager(t *testing.T) {
	ctx := daemontest.Bounded(t)
	s, p := standbyPair(t, 0)
	id := p.Identity()
	if id.Entity != "mgr.x" || id.PeerID != 777 || id.PeerFlags != 0 || id.PeerCookie == 0 || len(id.Addresses) != 1 || id.Addresses[0].Endpoint.Port() != 0 || id.PeerSupported != policy.MgrMgrPeerFeatures || id.PeerRequired != messenger.RequiredFeatures {
		t.Fatal(id)
	}
	if err := s.SendOpen(ctx, presence.ManagerOpen{Config: []byte("cfg"), ConfigDefaults: []byte("defaults")}); err != nil {
		t.Fatal(err)
	}
	if m, err := p.Next(ctx); err != nil || m.Open == nil || m.Open.DaemonName != "x" || m.Open.ServiceName != "" || m.Open.ServiceDaemon || string(m.Open.Config) != "cfg" || string(m.Open.ConfigDefaults) != "defaults" {
		t.Fatal(m, err)
	}
	if err := p.Configure(ctx, cephmgr.MgrConfigureData{StatsPeriod: 2}); err != nil {
		t.Fatal(err)
	}
	if m, err := s.Next(ctx); err != nil || m.Configure == nil || m.Configure.StatsPeriod != 2*time.Second || m.Generation != s.Generation() {
		t.Fatal(m, err)
	}
	_ = p.Close()
	if _, err := s.Next(ctx); !errors.Is(err, ErrPeerExpired) {
		t.Fatal(err)
	}
	if err := s.SendOpen(ctx, presence.ManagerOpen{}); !errors.Is(err, ErrPeerExpired) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal(err)
	}
}
