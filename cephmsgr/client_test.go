package cephmsgr

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
)

func mockCredential() (ceph.Key, []byte) {
	encoded := clienttest.Credential()
	k, _ := ceph.ParseKey(base64.StdEncoding.EncodeToString(encoded))
	return k, encoded
}

func mockOptions(t *testing.T, release byte, fsid [16]byte) Options {
	t.Helper()
	key, _ := mockCredential()
	return Options{Monitors: []string{"192.0.2.1:3300"}, Identity: "client.test", Key: key, ConnectTimeout: time.Second, DialContext: clienttest.Dialer(release, fsid)}
}

func TestNativeMONAndMGRCommandPath(t *testing.T) {
	fsid := [16]byte{1, 2, 3}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, mockOptions(t, 20, fsid))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	input := []byte{0, 0xff, 0x7f}
	command := ceph.Command{JSON: []byte(`{"prefix":"status"}`), Input: input}
	for _, call := range []func(context.Context, ceph.Command) (ceph.Result, error){c.MonCommand, c.MgrCommand} {
		result, err := call(ctx, command)
		if err != nil || !bytes.Equal(result.Data, input) || result.Message != "status text" {
			t.Fatal(result, err)
		}
		result, err = call(ctx, ceph.Command{JSON: []byte(`{"prefix":"deny"}`)})
		var serverError *ceph.CommandError
		if result.Code != -13 || !errors.As(err, &serverError) || serverError.Code != -13 {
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
func TestMinimumReleaseAndPinnedFSID(t *testing.T) {
	fsid := [16]byte{1}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// Each refusal must name its own admission check: a release refusal is
	// maps.ErrRelease, a cluster refusal the FSID mismatch, neither an
	// authentication rejection, and no client is returned.
	var rejected *ceph.AuthenticationError
	c, err := Dial(ctx, mockOptions(t, 19, fsid))
	if c != nil || !errors.Is(err, maps.ErrRelease) || errors.As(err, &rejected) || strings.Contains(fmt.Sprint(err), "FSID") {
		if c != nil {
			c.Close()
		}
		t.Fatal("Squid accepted or refused for another reason", err)
	}
	options := mockOptions(t, 20, fsid)
	options.ExpectedFSID = "02000000-0000-0000-0000-000000000000"
	c, err = Dial(ctx, options)
	if c != nil || errors.Is(err, maps.ErrRelease) || errors.As(err, &rejected) || fmt.Sprint(err) != "ceph: monitor FSID mismatch" {
		if c != nil {
			c.Close()
		}
		t.Fatal("wrong cluster accepted or refused for another reason", err)
	}
	options.ExpectedFSID = "01000000-0000-0000-0000-000000000000"
	if c, err = Dial(ctx, options); err != nil {
		t.Fatal("the expected cluster was refused", err)
	}
	c.Close()
}
func TestManagerMapChangeSelectsNewDaemon(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, mockOptions(t, 20, [16]byte{1}))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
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
