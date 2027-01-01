package integration_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// crashReport is the part of a crash module record that this test writes and
// reads back.
type crashReport struct {
	ID        string `json:"crash_id"`
	Timestamp string `json:"timestamp"`
	Entity    string `json:"entity_name"`
	Note      string `json:"ceph_msgr_note"`
}

// crashStoreKey is the MON config-key under which the stock crash module
// stores a report (PyModule::mgr_store_prefix, module name, "crash/<id>").
func crashStoreKey(id string) string { return "mgr/crash/crash/" + id }

// crashRefused reports whether the crash module refused a command with this
// message and with the status of the selected release: a positive EINVAL, which
// is no error, or since Umbrella a negative one.
func crashRefused(t *testing.T, result ceph.Result, err error, message string) bool {
	t.Helper()
	if !strings.Contains(result.Message, message) {
		return false
	}
	if testcluster.FixtureRelease(t).Number < 21 {
		return err == nil && result.Code == cephEINVAL
	}
	var refused *ceph.CommandError
	var unknown *messenger.OutcomeUnknownError
	return errors.As(err, &refused) && !errors.As(err, &unknown) && result.Code == -cephEINVAL && refused.Code == -cephEINVAL
}

// readCrashStore reads a crash record from the MON's config-key store through
// an independent client. A missing key is reported as ok=false.
func readCrashStore(ctx context.Context, observer *control.Client, id string) (crashReport, bool, error) {
	command, _ := json.Marshal(map[string]string{"prefix": "config-key get", "key": crashStoreKey(id)})
	result, err := observer.MonCommand(ctx, ceph.Command{JSON: command})
	var server *ceph.CommandError
	if errors.As(err, &server) && server.Code == -cephENOENT && result.Code == -cephENOENT {
		return crashReport{}, false, nil
	}
	if err != nil {
		return crashReport{}, false, err
	}
	var report crashReport
	if err := json.Unmarshal(result.Data, &report); err != nil {
		return crashReport{}, true, fmt.Errorf("stored crash record is not JSON: %w", err)
	}
	return report, true, nil
}

// MgrCommand bulk input against a stock MGR module, with an independent
// postcondition, and Tell input on the four Tell channels.
//
// `crash post` of the always-on crash module takes its report from the
// command input (ceph/ceph/blob/v20.2.4/src/pybind/mgr/crash/module.py). The
// manager hands the input to the module as a UTF-8 string
// (ceph/ceph/blob/v20.2.4/src/mgr/ActivePyModule.cc), and the module stores
// the report with set_store, which returns only after the MON accepted
// config-key mgr/crash/crash/<id> (ceph/ceph/blob/v20.2.4/src/mgr/ActivePyModules.cc).
// A separate client reads that key from the MON. The timestamp is 30 days old:
// newer than the module's one-year prune, older than its two-week health
// warning, so no health check changes.
//
// Cells:
//   - applied: a report with a multi-byte UTF-8 field is posted once; the MON
//     key holds the module's serialization of exactly those fields.
//   - module status: malformed input returns the module's own status and
//     text unchanged, and nothing is stored; a module command that takes no
//     input refuses one with -22. Quincy has no check for that input: the call
//     of the module's function fails, and the text is Python's
//     (ceph/ceph/blob/v17.2.8/src/pybind/mgr/mgr_module.py). The crash module refuses with a positive 22
//     before Umbrella, which is a Result without a CommandError, and with -22
//     since then (ceph/ceph/blob/v21.2.2/src/pybind/mgr/crash/module.py).
//   - canceled before transmission: a client's dial to the manager is held
//     and the post is canceled; it returns the bare context error, the dial
//     never produced a connection, nothing is stored, and the same client
//     then reads the absence through the manager (22 or -22, "not found").
//   - Tell input: MonTell, MgrTell, MonTellTo and MgrTellTo of `version`
//     with binary input answer exactly as without it. The stock daemons
//     decode MCommand's data segment and pass it to their admin-socket
//     handlers, which ignore it (ceph/ceph/blob/v20.2.4/src/common/ceph_context.cc);
//     consumption of Tell input is not shown.
//
// Binary (non-UTF-8) module input is not tested: the manager cannot build the
// module's string from it. Cleanup removes each report once with `crash rm`
// and requires its MON key to be absent.
//
//scenario:covers CLIENT to MON/MGR
func TestCephManagerCommandInputIntegration(t *testing.T) {
	ordinaryLogFixture(t)
	c, ctx := fixtureClient(t, 2*time.Minute)
	observer, err := control.Dial(ctx, integrationOptions(t))
	if err != nil {
		t.Fatal("authenticate independent observer", err)
	}
	t.Cleanup(func() { _ = observer.Close() })
	if observer.Snapshot().GlobalID == c.Snapshot().GlobalID {
		t.Fatal("observer shares the subject's client identity")
	}
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	token := fmt.Sprintf("%x", nonce)
	stamp := time.Now().UTC().Add(-30 * 24 * time.Hour)
	timestamp := stamp.Format("2006-01-02T15:04:05.000000")
	newID := func(cell string) string {
		return stamp.Format("2006-01-02T15:04:05.000000Z") + "_ceph-msgr-" + cell + "-" + token
	}
	applied, malformed, canceled := newID("applied"), newID("malformed"), newID("canceled")

	// Register the checked cleanup before the first change, on a context
	// that outlives the body's.
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		admin, err := control.Dial(cleanup, integrationOptions(t))
		if err != nil {
			t.Error("cleanup client", err)
			return
		}
		defer cleanuptest.Close(admin)
		for _, id := range []string{applied, malformed, canceled} {
			command, _ := json.Marshal(map[string]string{"prefix": "crash rm", "id": id})
			// Submitted once per report; `crash rm` of an absent ID succeeds.
			if result, err := admin.MgrCommand(cleanup, ceph.Command{JSON: command}); err != nil || result.Code != 0 {
				t.Error("crash rm", id, result.Code, err)
				continue
			}
			if _, present, err := readCrashStore(cleanup, admin, id); err != nil || present {
				t.Error("crash report still stored after cleanup", id, present, err)
			}
		}
	})
	for _, id := range []string{applied, malformed, canceled} {
		if _, present, err := readCrashStore(ctx, observer, id); err != nil || present {
			t.Fatal("random crash ID was not absent before the test", id, present, err)
		}
	}
	post := func(id, note string) ceph.Command {
		input, _ := json.Marshal(crashReport{ID: id, Timestamp: timestamp, Entity: "client.ceph-msgr-test", Note: note})
		return ceph.Command{JSON: []byte(`{"prefix":"crash post"}`), Input: input}
	}

	t.Run("applied_bulk_input", func(t *testing.T) {
		note := "bulk input é中\U0001f600 " + strings.Repeat("x", 16<<10)
		command := post(applied, note)
		result, err := c.MgrCommand(ctx, command)
		if err != nil || result.Code != 0 {
			t.Fatal("crash post with bulk input", result.Code, result.Message, err)
		}
		report, present, err := readCrashStore(ctx, observer, applied)
		want := crashReport{ID: applied, Timestamp: timestamp, Entity: "client.ceph-msgr-test", Note: note}
		if err != nil || !present || report != want {
			t.Fatal("the MON does not hold the module's record of the posted input", present, err, report.ID, len(report.Note))
		}
	})

	t.Run("module_status_is_preserved", func(t *testing.T) {
		command := post(malformed, "")
		command.Input = bytes.Replace(command.Input, []byte(`"timestamp":`), []byte(`"time":`), 1)
		result, err := c.MgrCommand(ctx, command)
		if !crashRefused(t, result, err, "malformed crash metadata") || len(result.Data) != 0 {
			t.Fatal("the module's status was not returned unchanged", result.Code, result.Message, err)
		}
		if _, present, err := readCrashStore(ctx, observer, malformed); err != nil || present {
			t.Fatal("a refused report was stored", present, err)
		}
		result, err = c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"balancer status"}`), Input: []byte("unexpected input")})
		var server *ceph.CommandError
		var unknown *messenger.OutcomeUnknownError
		refusal := "not supported"
		if testcluster.FixtureRelease(t).Number < 18 {
			refusal = "got an unexpected keyword argument 'inbuf'"
		}
		if !errors.As(err, &server) || errors.As(err, &unknown) || result.Code != -cephEINVAL || server.Code != result.Code || !strings.Contains(result.Message, refusal) {
			t.Fatal("a module command without input did not refuse the input", result.Code, result.Message, err)
		}
	})

	t.Run("canceled_before_transmission", func(t *testing.T) {
		options := integrationOptions(t)
		plain := options.DialContext
		var mu sync.Mutex
		hold, attempts, connections := true, 0, 0
		reached := make(chan struct{})
		var reachedOnce sync.Once
		options.DialContext = func(dialCtx context.Context, network, endpoint string) (net.Conn, error) {
			if _, role, _ := testcluster.SplitPeer(endpoint); !strings.HasPrefix(role, "mgr.") {
				return plain(dialCtx, network, endpoint)
			}
			mu.Lock()
			attempts++
			held := hold
			mu.Unlock()
			if held {
				reachedOnce.Do(func() { close(reached) })
				<-dialCtx.Done()
				return nil, dialCtx.Err()
			}
			conn, err := plain(dialCtx, network, endpoint)
			if err == nil {
				mu.Lock()
				connections++
				mu.Unlock()
			}
			return conn, err
		}
		subject, err := control.Dial(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(subject)
		call, cancel := context.WithCancel(ctx)
		defer cancel()
		type outcome struct {
			result ceph.Result
			err    error
		}
		done := make(chan outcome, 1)
		go func() {
			result, err := subject.MgrCommand(call, post(canceled, "never sent"))
			done <- outcome{result, err}
		}()
		select {
		case <-reached:
		case got := <-done:
			t.Fatal("the post ended before its manager dial", got.result.Code, got.err)
		case <-ctx.Done():
			t.Fatal("the post never dialed the manager", ctx.Err())
		}
		cancel()
		var got outcome
		select {
		case got = <-done:
		case <-ctx.Done():
			t.Fatal("cancellation did not end the held post", ctx.Err())
		}
		if !knownUnsent(got.result, got.err) || !errors.Is(got.err, context.Canceled) {
			t.Fatal("a post canceled before transmission was not a known-unsent cancellation", got.err)
		}
		mu.Lock()
		hold = false
		held, opened := attempts, connections
		mu.Unlock()
		if held < 1 || opened != 0 {
			t.Fatal("the canceled post reached a manager connection", held, opened)
		}
		if _, present, err := readCrashStore(ctx, observer, canceled); err != nil || present {
			t.Fatal("a post canceled before transmission was stored", present, err)
		}
		info, _ := json.Marshal(map[string]string{"prefix": "crash info", "id": canceled})
		result, err := subject.MgrCommand(ctx, ceph.Command{JSON: info})
		if !crashRefused(t, result, err, "not found") {
			t.Fatal("the manager knows the canceled report, or the client did not recover", result.Code, result.Message, err)
		}
		mu.Lock()
		opened = connections
		mu.Unlock()
		if opened != 1 {
			t.Fatal("the read after cancellation did not use one new manager connection", opened)
		}
	})

	t.Run("tell_input", func(t *testing.T) {
		state := c.Snapshot()
		if len(state.Monitor.Members) == 0 || state.Manager.Name == "" {
			t.Fatal("no MON member or active manager name", state.Monitor.Members, state.Manager.Name)
		}
		monName, mgrName := state.Monitor.Members[0].Name, state.Manager.Name
		version := ceph.Command{JSON: []byte(`{"prefix":"version","format":"json"}`)}
		withInput := ceph.Command{JSON: version.JSON, Input: bytes.Repeat([]byte{0, 255, 13, 10, 1}, 4096)}
		for _, channel := range []struct {
			name string
			call func(context.Context, ceph.Command) (ceph.Result, error)
		}{
			{"MonTell", c.MonTell},
			{"MgrTell", c.MgrTell},
			{"MonTellTo", func(ctx context.Context, command ceph.Command) (ceph.Result, error) {
				return c.MonTellTo(ctx, monName, command)
			}},
			{"MgrTellTo", func(ctx context.Context, command ceph.Command) (ceph.Result, error) {
				return c.MgrTellTo(ctx, mgrName, command)
			}},
		} {
			plain, err := channel.call(ctx, version)
			if err != nil || plain.Code != 0 || !json.Valid(plain.Data) {
				t.Fatal(channel.name, "version without input", plain.Code, err)
			}
			got, err := channel.call(ctx, withInput)
			if err != nil || got.Code != plain.Code || got.Message != plain.Message || !bytes.Equal(got.Data, plain.Data) {
				t.Fatal(channel.name, "a Tell with binary input was not answered as without it", got.Code, got.Message, err)
			}
		}
	})
}
