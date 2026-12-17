package control_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func fixtureRejectsOldProof(ctx context.Context, options control.Options, initial *cephx.Client) (bool, error) {
	for _, seed := range options.Monitors {
		endpoint, address, err := connect.SeedAddress(seed)
		if err != nil {
			return false, err
		}
		// Probe an isolated copy. An accepted probe may receive new tickets,
		// but must never refresh the old proof whose disposal we are observing.
		candidate := *initial
		candidate.Tickets = make(map[uint32]cephx.Ticket, len(initial.Tickets))
		for service, ticket := range initial.Tickets {
			candidate.Tickets[service] = ticket
		}
		probe, cancel := context.WithTimeout(ctx, 3*time.Second)
		conn, err := options.DialContext(probe, "tcp", endpoint)
		if err == nil {
			var transport *messenger.Transport
			transport, err = policy.Handshake(probe, conn, policy.DialOptions{Target: address,
				Role:    1,
				Auth:    policy.MonAuth{Client: &candidate},
				Mode:    connect.Mode(options.ConnectionMode),
				Limit:   options.MaxFrameSize,
				Timeout: 3 * time.Second})
			if transport != nil {
				_ = transport.Conn.Close()
			}
		}
		cancel()
		if err == nil {
			return false, nil
		}
		var rejection *ceph.AuthenticationError
		if !errors.As(err, &rejection) {
			if messenger.RetryableSetupError(err) {
				return false, nil
			}
			return false, err
		}
		if rejection.Method != 2 || rejection.Code != -13 {
			return false, err
		}
	}
	return true, nil
}

// TestCephExpiredTicketRecoveryIntegration checks global ID handling with
// expired tickets under the fixture's secure reclaim policy.
//
//scenario:suite mon-mgr.aes256k.ip4.expiry-1 key=aes256k service=aes256k family=4 stress= expiry=1
//scenario:covers Messenger/CephX
//fixture:isolated stops all MONs until tickets expire; start waits for quorum only, MGR and daemon re-auth not proven
func TestCephExpiredTicketRecoveryIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" || os.Getenv("CEPH_MSGR_TEST_EXPIRE_TICKETS") != "1" {
		t.Skip("requires an isolated ticket expiration fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c, err := control.Dial(ctx, controltest.NativeOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	setting, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"config show","who":"mon.a","key":"auth_allow_insecure_global_id_reclaim"}`)})
	if err != nil || strings.TrimSpace(string(setting.Data)) != "false" {
		t.Fatal("fixture does not enforce secure global ID reclaim", err, string(setting.Data))
	}
	initial := client.Of(c).SnapshotAuth()
	if err := controlFixtureMonitors(ctx, controlDir, false); err != nil {
		t.Fatal(err)
	}
	// Expire the actual Ceph-issued authentication ticket while no MON can
	// renew it. Tentacle may still accept its cryptographic proof for global
	// ID reclaim while the corresponding rotating secret remains available.
	wait := time.Until(initial.Tickets[ceph.EntityTypeAuth].Expires.Add(time.Second))
	if wait <= 0 {
		t.Fatal("fixture did not issue a current ticket")
	}
	select {
	case <-time.After(wait):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := controlFixtureMonitors(ctx, controlDir, true); err != nil {
		t.Fatal(err)
	}
	result, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)})
	if err != nil {
		var rejection *ceph.AuthenticationError
		if !errors.As(err, &rejection) || rejection.Code != -13 {
			t.Fatal("expired ticket did not recover or preserve an explicit rejection", err)
		}
		// Acceptance depends on whether the MON still has this ticket's
		// rotating secret. A new caller-created client authenticates with its
		// long-term key; the rejected client must not reset its identity itself.
		fresh, freshErr := control.Dial(ctx, controltest.NativeOptions(t))
		if freshErr != nil {
			t.Fatal("fresh authentication after expired proof rejection", freshErr)
		}
		defer cleanuptest.Close(fresh)
		if err := fixtureRecoveryRead(ctx, fresh, false); err != nil {
			t.Fatal(err)
		}
		if client.Of(fresh).SnapshotAuth().GlobalID == initial.GlobalID || client.Of(c).SnapshotAuth().GlobalID != initial.GlobalID {
			t.Fatal("rejected identity was automatically reclaimed")
		}
		t.Logf("expired proof rejected with code=%d; explicit fresh Dial obtained a new identity", rejection.Code)
		return
	}
	if !json.Valid(result.Data) {
		t.Fatal("MON after authentication ticket expiration", err)
	}
	current := client.Of(c).SnapshotAuth()
	if current.GlobalID != initial.GlobalID || !current.Tickets[ceph.EntityTypeAuth].Expires.After(initial.Tickets[ceph.EntityTypeAuth].Expires) {
		t.Fatal("accepted reclaim did not preserve identity and renew the ticket", initial.GlobalID, current.GlobalID)
	}
	t.Logf("strict reclaim: global ID=%d retained after ticket lifetime expired and renewed", current.GlobalID)
}

// TestCephDiscardedTicketProofIntegration checks the old ticket proof with an
// independent authentication attempt at the controlled setup barrier.
//
//scenario:covers Messenger/CephX
//fixture:isolated stops all MONs for about 48s while keys rotate; start waits for quorum only, MGR availability not proven
func TestCephDiscardedTicketProofIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" || os.Getenv("CEPH_MSGR_TEST_EXPIRE_TICKETS") != "1" {
		t.Skip("requires an isolated ticket expiration fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	options := controltest.NativeOptions(t)
	dial := options.DialContext
	var blocked atomic.Bool
	blockedSetup := make(chan struct{})
	var blockOnce sync.Once
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if blocked.Load() {
			blockOnce.Do(func() { close(blockedSetup) })
			return nil, io.EOF
		}
		return dial(ctx, network, endpoint)
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	blocked.Store(true)
	if err := controlFixtureMonitors(ctx, controlDir, false); err != nil {
		t.Fatal(err)
	}
	// Capture the proof after the coordinator reaches a blocked setup. A
	// renewal already in progress when blocking started must settle first.
	select {
	case <-blockedSetup:
	case <-ctx.Done():
		t.Fatal("recovery did not reach the setup barrier", ctx.Err())
	}
	initial := client.Of(c).SnapshotAuth()
	client.Of(c).Mu.Lock()
	preservedAuth := client.Of(c).Auth
	client.Of(c).Mu.Unlock()
	// Stop this client's recovery while the proof ages. MON persistence can
	// briefly retain an old secret after restart, so let the running quorum
	// complete rotation before allowing this client to reclaim its identity.
	select {
	case <-time.After(4 * 12 * time.Second):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := controlFixtureMonitors(ctx, controlDir, true); err != nil {
		t.Fatal(err)
	}
	probeOptions := *client.OptionsOf[control.Client, control.Options](c)
	probeOptions.DialContext = dial
	started := time.Now()
	for {
		rejected, err := fixtureRejectsOldProof(ctx, probeOptions, initial)
		if err != nil {
			t.Fatal("independent old-proof authentication probe", err)
		}
		if rejected {
			break
		}
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
			t.Fatal("MONs did not discard the preserved authentication proof", ctx.Err())
		}
	}
	t.Logf("all MONs reject preserved auth secret ID=%d with -13 after %s of running quorum", initial.Tickets[ceph.EntityTypeAuth].SecretID, time.Since(started).Round(time.Millisecond))
	client.Of(c).Mu.Lock()
	unchanged := client.Of(c).Auth == preservedAuth
	client.Of(c).Mu.Unlock()
	if !unchanged {
		t.Fatal("blocked client replaced the proof whose disposal was observed")
	}
	blocked.Store(false)
	for _, call := range []func(context.Context, ceph.Command) (ceph.Result, error){c.MonCommand, c.MgrCommand} {
		_, err := call(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)})
		var rejection *ceph.AuthenticationError
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &rejection) || rejection.Code != -13 || errors.As(err, &unknown) {
			t.Fatal("discarded proof did not block command admission with the server rejection", err)
		}
	}
	fresh, err := control.Dial(ctx, controltest.NativeOptions(t))
	if err != nil {
		t.Fatal("explicit fresh authentication", err)
	}
	defer cleanuptest.Close(fresh)
	if err := fixtureRecoveryRead(ctx, fresh, false); err != nil {
		t.Fatal(err)
	}
	if client.Of(c).SnapshotAuth().GlobalID != initial.GlobalID || client.Of(fresh).SnapshotAuth().GlobalID == initial.GlobalID {
		t.Fatal("rejected client silently replaced its identity")
	}
	t.Log("discarded proof: server rejection blocks MON/MGR admission; explicit fresh Dial succeeds")
}
