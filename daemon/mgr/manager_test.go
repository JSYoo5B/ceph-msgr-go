package mgr

import (
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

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
