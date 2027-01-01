package integration_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// TestCephRejectedKeyIntegration checks the server rejection code for one
// incorrect credential without exercising key rotation.
//
//scenario:covers Messenger/CephX
func TestCephRejectedKeyIntegration(t *testing.T) {
	options := integrationOptions(t)
	encoded, err := os.ReadFile(os.Getenv("CEPH_MSGR_KEY_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	keyBytes, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(encoded)))
	if err != nil {
		t.Fatal(err)
	}
	keyBytes[len(keyBytes)-1] ^= 1
	options.Key, err = ceph.ParseKey(base64.StdEncoding.EncodeToString(keyBytes))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c, err := control.Dial(ctx, options)
	if c != nil {
		_ = c.Close()
		t.Fatal("incorrect credential authenticated")
	}
	var rejected *ceph.AuthenticationError
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &rejected) || rejected.Method != 2 || rejected.Code >= 0 || errors.As(err, &unknown) {
		t.Fatal("authentication rejection lost server code", err)
	}
}

// TestCephCommandErrorsAndBinaryOutputIntegration checks server status for an
// unknown command and binary PG map output without interpreting the map.
//
//spec:live MON/MGR commands
//scenario:covers CLIENT to MON/MGR
func TestCephCommandErrorsAndBinaryOutputIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c, err := control.Dial(ctx, integrationOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	for _, call := range []func(context.Context, ceph.Command) (ceph.Result, error){c.MonCommand, c.MgrCommand} {
		result, err := call(ctx, ceph.Command{JSON: []byte(`{"prefix":"__ceph_msgr_missing_command__"}`)})
		var serverError *ceph.CommandError
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &serverError) || result.Code != -cephEINVAL || serverError.Code != result.Code || errors.As(err, &unknown) || result.Message == "" {
			t.Fatal("unknown command reply lost server code/status", result, err)
		}
	}
	result, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"pg getmap"}`)})
	if err != nil || len(result.Data) < 16 || json.Valid(result.Data) || !bytes.ContainsRune(result.Data, 0) {
		t.Fatal("MGR binary pg map", err, len(result.Data))
	}
}

// TestCephReadOnlyPermissionsIntegration checks that MON and MGR reads
// succeed and writes return -EACCES with the separate client.readonly key.
// The refusals apply only to the capabilities assigned to that identity.
//
//scenario:covers Messenger/CephX
func TestCephReadOnlyPermissionsIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" {
		t.Skip("mutation rejection checks require the disposable fixture")
	}
	options := restrictedOptions(t, "readonly")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	for _, tc := range []struct {
		call  func(context.Context, ceph.Command) (ceph.Result, error)
		read  string
		write string
	}{
		{c.MonCommand, `{"prefix":"status","format":"json"}`, `{"prefix":"config set","who":"global","name":"debug_ms","value":"0"}`},
		{c.MgrCommand, `{"prefix":"pg stat","format":"json"}`, `{"prefix":"pg scrub","pgid":"1.0"}`},
	} {
		if _, err := tc.call(ctx, ceph.Command{JSON: []byte(tc.read)}); err != nil {
			t.Fatal("read permission failed", err)
		}
		result, err := tc.call(ctx, ceph.Command{JSON: []byte(tc.write)})
		var denied *ceph.CommandError
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &denied) || denied.Code != -cephEACCES || result.Code != -cephEACCES || errors.As(err, &unknown) {
			t.Fatal("write permission rejection lost", result, err)
		}
	}
}

// TestCephBinaryBulkInputIntegration reads back the binary config-key value
// sent as bulk input, covering the disposable key only.
//
//scenario:covers CLIENT to MON/MGR
func TestCephBinaryBulkInputIntegration(t *testing.T) {
	if os.Getenv("CEPH_MSGR_CONTROL_DIR") == "" {
		t.Skip("config-key writes require the disposable fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c, err := control.Dial(ctx, integrationOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	key := "ceph-msgr-go-" + rand.Text()
	command := func(op string) []byte {
		data, err := json.Marshal(map[string]string{"prefix": "config-key " + op, "key": key})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := c.MonCommand(cleanup, ceph.Command{JSON: command("rm")}); err != nil {
			t.Error("remove disposable config key", err)
		}
	}()
	input := binaryConfigValue(key)
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: command("set"), Input: input}); err != nil {
		t.Fatal("binary bulk input", err)
	}
	result, err := c.MonCommand(ctx, ceph.Command{JSON: command("get")})
	if err != nil || !bytes.Equal(result.Data, input) {
		t.Fatal("binary config-key value changed", err, len(result.Data))
	}
}

// Bind the binary contents to the key so a stale read cannot satisfy a new write.
func binaryConfigValue(key string) []byte {
	return append(bytes.Repeat([]byte{0, 255, 13, 10, 1}, 8192), key...)
}
