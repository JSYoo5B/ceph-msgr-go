package control

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

func mockOptions(t *testing.T, release byte, fsid [16]byte) Options {
	t.Helper()
	key, cred := clienttest.CredentialKey(t)
	if release < 19 {
		key, cred = clienttest.AESCredential(t)
	}
	return Options{Monitors: []string{"192.0.2.1:3300"}, Identity: "client.test", Key: key, ConnectTimeout: time.Second, DialContext: clienttest.DialerWithCredential(t, release, fsid, cred)}
}

func TestSyntheticMONAndMGRCommandPath(t *testing.T) {
	for release := byte(17); release <= 21; release++ {
		t.Run(fmt.Sprint(release), func(t *testing.T) { testControlRelease(t, release) })
	}
}
func testControlRelease(t *testing.T, release byte) {
	fsid := [16]byte{1, 2, 3}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	opts := mockOptions(t, release, fsid)
	c, err := Dial(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	if mon, err := c.WaitMonMap(ctx, 0); err != nil || mon.MinimumRelease != release || mon.MapEpoch != 1 {
		t.Fatal(mon, err)
	}
	if mgr, err := c.WaitMgrMap(ctx, 0); err != nil || mgr.GlobalID != 99 || mgr.MapEpoch != 1 {
		t.Fatal(mgr, err)
	}
	input := []byte{0, 0xff, 0x7f}
	command := ceph.Command{JSON: []byte(`{"prefix":"status"}`), Input: input}
	for _, call := range []func(context.Context, ceph.Command) (ceph.Result, error){c.MonCommand, c.MgrCommand} {
		result, err := call(ctx, command)
		if err != nil || !bytes.Equal(result.Data, input) || result.Message != "status text" {
			t.Fatal(result, err)
		}
		result, err = call(ctx, ceph.Command{JSON: []byte(`{"prefix":"deny"}`)})
		var serverError *ceph.CommandError
		if result.Code != -cephEACCES || !errors.As(err, &serverError) || serverError.Code != -cephEACCES {
			t.Fatal("server code lost", result, err)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.MonCommand(ctx, command); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("closed client", err)
	}
}

// Quincy and Reef are admitted, so the profile check must refuse here. The error
// text tells it from the refusal of the MonMap, which is ceph.ErrRelease too.
func TestReleasesBelowSquidRefuseUnsupportedProfiles(t *testing.T) {
	for _, release := range []uint8{17, 18} {
		t.Run(fmt.Sprint(release), func(t *testing.T) { testUnsupportedProfiles(t, release) })
	}
}

func testUnsupportedProfiles(t *testing.T, release uint8) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	options := mockOptions(t, release, [16]byte{1})
	_, cred := clienttest.AESCredential(t)
	service := uint32(ceph.EntityTypeMDS)
	options.DialContext = func(_ context.Context, _, endpoint string) (net.Conn, error) {
		if endpoint != "192.0.2.1:3300" {
			return nil, fmt.Errorf("unexpected non-MON dial %s", endpoint)
		}
		conn, peer := net.Pipe()
		clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{Role: uint8(ceph.EntityTypeMon), Release: release, Credential: cred, ServerFeatures: clienttest.Profile(release).Supported, FSID: [16]byte{1}, Services: ceph.EntityTypeAuth | ceph.EntityTypeMgr | service, Action: clienttest.ControlScript})
		return conn, nil
	}
	options.EnableMDS, options.EnableCephFS, options.EnableCephFSCharmap = true, true, true
	if c, err := Dial(ctx, options); c != nil || !errors.Is(err, ceph.ErrRelease) || !strings.Contains(err.Error(), "CHARMAP") {
		if c != nil {
			_ = c.Close()
		}
		t.Fatalf("CHARMAP admission: %v", err)
	}
	options.EnableMDS, options.EnableCephFS, options.EnableCephFSCharmap = false, false, false
	service = ceph.EntityTypeOSD
	options.EnableOSD = true
	options.OSDProfile = OSDProfileReplicatedPGRequestV9ReplyV8
	c, err := Dial(ctx, options)
	if c != nil {
		_ = c.Close()
	}
	if c != nil || !errors.Is(err, ceph.ErrRelease) || !strings.Contains(err.Error(), "v9") {
		t.Fatalf("v9 admission: %v", err)
	}
}

func TestMinimumReleaseAndPinnedFSID(t *testing.T) {
	fsid := [16]byte{1}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// Each refusal must name its own admission check: a release refusal is
	// ceph.ErrRelease, a cluster refusal the FSID mismatch, neither an
	// authentication rejection, and no client is returned.
	var rejected *ceph.AuthenticationError
	c, err := Dial(ctx, mockOptions(t, 16, fsid))
	if c != nil || !errors.Is(err, ceph.ErrRelease) || errors.As(err, &rejected) || strings.Contains(fmt.Sprint(err), "FSID") {
		if c != nil {
			_ = c.Close()
		}
		t.Fatal("Pacific accepted or refused for another reason", err)
	}
	options := mockOptions(t, 17, fsid)
	options.ExpectedFSID = ceph.FSID{2}
	c, err = Dial(ctx, options)
	if c != nil || errors.Is(err, ceph.ErrRelease) || errors.As(err, &rejected) || fmt.Sprint(err) != "ceph: monitor FSID mismatch" {
		if c != nil {
			_ = c.Close()
		}
		t.Fatal("wrong cluster accepted or refused for another reason", err)
	}
	options.ExpectedFSID = ceph.FSID{1}
	if c, err = Dial(ctx, options); err != nil {
		t.Fatal("the expected cluster was refused", err)
	}
	_ = c.Close()
}
func TestManagerMapChangeSelectsNewDaemon(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, mockOptions(t, 20, [16]byte{1}))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	command := ceph.Command{JSON: []byte(`{"prefix":"status"}`)}
	if _, err := c.MgrCommand(ctx, command); err != nil {
		t.Fatal(err)
	}
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"switch"}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.MgrCommand(ctx, command); err != nil {
		t.Fatal(err)
	}
	c.core.Mu.Lock()
	id := c.core.MgrMap.GlobalID
	c.core.Mu.Unlock()
	if id != 100 {
		t.Fatal("stale manager")
	}
}

func TestMDSConnectionLimitBeforeDial(t *testing.T) {
	for _, limit := range []int{-1, 0, 1, 1024, 1025} {
		opts := mockOptions(t, 20, [16]byte{1})
		opts.EnableMDS = true
		opts.MaxMDSConnections = limit
		err := normalizeOptions(&opts)
		if limit < 0 || limit > 1024 {
			if err == nil || err.Error() != "ceph: MaxMDSConnections must be between 1 and 1024" {
				t.Fatalf("limit %d: %v", limit, err)
			}
			continue
		}
		want := limit
		if limit == 0 {
			want = 16
		}
		if err != nil || opts.MaxMDSConnections != want {
			t.Fatalf("limit %d normalized to %d: %v", limit, opts.MaxMDSConnections, err)
		}
	}
}
