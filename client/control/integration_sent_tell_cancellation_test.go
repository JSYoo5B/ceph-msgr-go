package control_test

import (
	"context"
	"errors"
	"flag"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// sentTellCancellationSelector exclusively selects the cell: it ends MON and
// MGR sessions on purpose, so broad selections skip it. The name predates the
// two ordinary command channels the cell also covers.
const sentTellCancellationSelector = "^TestCephSentTellCancellationIntegration$"

// sentTellVersionCommand is the read-only daemon-local command of the cell.
// Padding makes its one local write recognizable without decoding a frame.
func sentTellVersionCommand(padding int) ceph.Command {
	return ceph.Command{JSON: []byte(`{"prefix":"version","format":"json"}` + strings.Repeat(" ", padding))}
}

// sentMonVersionCommand is the read-only ordinary MON command of the cell.
func sentMonVersionCommand(padding int) ceph.Command {
	return ceph.Command{JSON: []byte(`{"prefix":"version","format":"json"}` + strings.Repeat(" ", padding))}
}

// sentMgrStatCommand is the read-only ordinary MGR module command of the cell.
func sentMgrStatCommand(padding int) ceph.Command {
	return ceph.Command{JSON: []byte(`{"prefix":"pg stat","format":"json"}` + strings.Repeat(" ", padding))}
}

// A command that was completely written and whose reply never reaches the
// caller, ended by the caller: once by canceling the call's context and once
// by Client.Close. Each of MonCommand, MgrCommand, MonTell, MonTellTo, MgrTell
// and MgrTellTo must return messenger.OutcomeUnknownError with that cause and must not
// transmit the command again. The command is read-only, so no daemon state is
// compared; "sent" means that the one padded local write returned and that
// bytes then arrived on its connection and were withheld. Nothing is decoded,
// so the cell runs in CRC and secure modes alike and attributes no byte to a
// reply.
//
// After a cancellation the test closes the withheld connection under a live
// session, so the next invocation may meet the ended connection: only a
// net.ErrClosed cause, bare or inside an unknown outcome, with no result, is
// tolerated there (which side it falls on depends on whether the session has
// recorded the loss), and the invocation after it must be answered. Not
// shown: that a daemon executed the command, a mutating command ended by the
// caller, cancellation of a partially written command or of a call still
// waiting for admission, and a server execution count.
//
//scenario:row mon-mgr.aes.ip4.crc.host.t-senttellcancellation key=aes service=aes mode=crc family=4 stress= runtime=host
//scenario:row mon-mgr.aes256k.ip4.host.t-senttellcancellation key=aes256k service=aes256k family=4 stress= runtime=host
//scenario:covers CLIENT to MON/MGR
//fixture:shareable sends only read-only version and pg stat commands, then cancels them or closes its own clients
func TestCephSentTellCancellationIntegration(t *testing.T) {
	if selected := flag.Lookup("test.run"); selected == nil || selected.Value.String() != sentTellCancellationSelector {
		t.Skip("sent Tell cancellation requires its exclusive selector " + sentTellCancellationSelector)
	}
	if os.Getenv("CEPH_MSGR_TEST_MGR_COUNT") != "2" {
		t.Skip("requires the ordinary two-MGR disposable fixture")
	}
	options := controltest.NativeOptions(t)
	observer, ctx := fixtureClient(t, 3*time.Minute)
	if _, err := observer.MgrTell(ctx, sentTellVersionCommand(0)); err != nil {
		t.Fatal("read the current active MGR", err)
	}
	client.Of(observer).Mu.Lock()
	manager := client.Of(observer).MgrMap.Name
	client.Of(observer).Mu.Unlock()
	if !mgrTellTargets[manager] {
		t.Fatal("the active MGR is not an owned fixture daemon", manager)
	}
	const monitor = "b"
	apis := []struct {
		name string
		// receiver reports whether a fixture role may carry the command.
		receiver func(role string) bool
		// command is the API's read-only command with trailing padding; marker
		// is a string its answered output contains.
		command func(padding int) ceph.Command
		marker  string
		call    func(context.Context, *control.Client, ceph.Command) (ceph.Result, error)
	}{
		{"MonCommand", func(role string) bool { return strings.HasPrefix(role, "mon.") }, sentMonVersionCommand, "version",
			func(ctx context.Context, c *control.Client, command ceph.Command) (ceph.Result, error) {
				return c.MonCommand(ctx, command)
			}},
		{"MgrCommand", func(role string) bool { return role == "mgr."+manager }, sentMgrStatCommand, "num_pg",
			func(ctx context.Context, c *control.Client, command ceph.Command) (ceph.Result, error) {
				return c.MgrCommand(ctx, command)
			}},
		{"MonTell", func(role string) bool { return strings.HasPrefix(role, "mon.") }, sentTellVersionCommand, "version",
			func(ctx context.Context, c *control.Client, command ceph.Command) (ceph.Result, error) {
				return c.MonTell(ctx, command)
			}},
		{"MonTellTo", func(role string) bool { return role == "mon."+monitor }, sentTellVersionCommand, "version",
			func(ctx context.Context, c *control.Client, command ceph.Command) (ceph.Result, error) {
				return c.MonTellTo(ctx, monitor, command)
			}},
		{"MgrTell", func(role string) bool { return role == "mgr."+manager }, sentTellVersionCommand, "version",
			func(ctx context.Context, c *control.Client, command ceph.Command) (ceph.Result, error) {
				return c.MgrTell(ctx, command)
			}},
		{"MgrTellTo", func(role string) bool { return role == "mgr."+manager }, sentTellVersionCommand, "version",
			func(ctx context.Context, c *control.Client, command ceph.Command) (ceph.Result, error) {
				return c.MgrTellTo(ctx, manager, command)
			}},
	}
	for _, api := range apis {
		for _, ending := range []string{"cancel", "close"} {
			t.Run(api.name+"_"+ending, func(t *testing.T) {
				subject := options
				dial := subject.DialContext
				var ledger paddedWriteLedger
				var connectionID atomic.Uint64
				// Only a connection to a daemon that may carry this API's command
				// can bind the gate.
				gate := newPaddedReplyGate(4096, api.receiver)
				subject.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
					conn, err := dial(ctx, network, endpoint)
					if err != nil {
						return nil, err
					}
					_, peer, _ := testcluster.SplitPeer(endpoint)
					return ledger.wrap(gate.wrap(conn, connectionID.Add(1), peer)), nil
				}
				c, err := control.Dial(ctx, subject)
				if err != nil {
					t.Fatal(err)
				}
				defer cleanuptest.Close(c)
				// Control: the unpadded command through the same API is answered,
				// and no write so far reached the padded size.
				if result, err := api.call(ctx, c, api.command(0)); err != nil || result.Code != 0 || !strings.Contains(string(result.Data), api.marker) {
					t.Fatal("read-only control command", err, result.Code, len(result.Data))
				}
				if _, _, bound := gate.binding(); bound || ledger.issued.Load() != 0 {
					t.Fatal("a write before the subject command reached the padded size", bound, ledger.issued.Load())
				}
				call, stop := context.WithCancel(ctx)
				defer stop()
				type outcome struct {
					result ceph.Result
					err    error
				}
				finished := make(chan outcome, 1)
				go func() {
					result, err := api.call(call, c, api.command(40<<10))
					finished <- outcome{result, err}
				}()
				// Sent: the padded write was issued, it returned, and bytes that
				// arrived on its connection afterwards were withheld.
				for _, signal := range []struct {
					name string
					done <-chan struct{}
				}{{"issued", gate.armed}, {"followed by withheld received bytes", gate.received}} {
					select {
					case <-signal.done:
					case got := <-finished:
						t.Fatal("the padded command ended before it was "+signal.name, got.err)
					case <-ctx.Done():
						t.Fatal("the padded command was never "+signal.name, ctx.Err())
					}
				}
				connection, receiver, _ := gate.binding()
				// Complete: every byte of the one padded write was accepted
				// without an error. A short or failed write does not count.
				if awaitPaddedWrites(t, ctx, &ledger.complete, 1); !ledger.once() || !api.receiver(receiver) {
					t.Fatal("the padded command was not written once and in full to its target", ledger.issued.Load(), ledger.complete.Load(), receiver)
				}
				select {
				case got := <-finished:
					t.Fatal("the caller ended while every received byte was withheld", got.err)
				default:
				}
				want := context.Canceled
				if ending == "cancel" {
					stop()
				} else {
					want = messenger.ErrClosed
					if err := c.Close(); err != nil {
						t.Fatal("Close with a sent command outstanding", err)
					}
				}
				select {
				case got := <-finished:
					var unknown *messenger.OutcomeUnknownError
					if !errors.As(got.err, &unknown) || !errors.Is(got.err, want) {
						t.Fatalf("a sent %s ended by %s lost its unknown outcome or its cause: %v", api.name, ending, got.err)
					}
					if got.result.Code != 0 || got.result.Message != "" || len(got.result.Data) != 0 {
						t.Fatal("an unanswered command gained an acknowledged server result", got.result)
					}
					t.Logf("%s to %s on connection %d, ended by %s after its one padded write: %v", api.name, receiver, connection, ending, got.err)
				case <-ctx.Done():
					t.Fatal("ending the caller did not release the sent command", ctx.Err())
				}
				read := func() (ceph.Result, error) { return api.call(ctx, c, api.command(0)) }
				answered := func(result ceph.Result, err error) bool {
					return err == nil && result.Code == 0 && strings.Contains(string(result.Data), api.marker)
				}
				if ending == "cancel" {
					// The withheld connection cannot deliver another reply. End
					// it. A session that still owns it learns of the loss from
					// its next use, so the first new invocation may fail on the
					// ended connection. Only that failure is tolerated: no
					// result field set, and the cause the locally closed
					// connection reports, bare or as an unknown outcome. The
					// invocation after it must be answered.
					if err := gate.closeHeld(); err != nil {
						t.Fatal("close the withheld connection", err)
					}
					result, err := read()
					if !answered(result, err) {
						if !metLocallyEndedConnection(result, err) {
							t.Fatal("the invocation that met the ended connection returned a result or another cause", err, result.Code, result.Message, len(result.Data))
						}
						t.Log("the first new invocation met the ended connection:", err)
						if result, err = read(); !answered(result, err) {
							t.Fatal("a new invocation after the canceled command", err, result.Code, len(result.Data))
						}
					}
				} else if result, err := read(); !errors.Is(err, messenger.ErrClosed) || errors.As(err, new(*messenger.OutcomeUnknownError)) || len(result.Data) != 0 {
					t.Fatal("an invocation on the closed client was not a known-unsent refusal", err)
				}
				// Nothing transmitted the padded command again, and the gate still
				// holds only its connection.
				if held, _, _ := gate.binding(); !ledger.once() || held != connection {
					t.Fatal("a padded write was issued again or the gate was rebound", ledger.issued.Load(), ledger.complete.Load(), held, connection)
				}
			})
		}
	}
}
