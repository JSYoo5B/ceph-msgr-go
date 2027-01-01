package integration_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

type nativeMDSCommands struct {
	Source           string `json:"source_commit"`
	Token            string `json:"token"`
	FSID             string `json:"fsid"`
	FSCID            int32  `json:"fscid"`
	FSName           string `json:"fs_name"`
	MDSGID           uint64 `json:"mds_gid"`
	Identity         string `json:"client_identity"`
	ReadonlyIdentity string `json:"readonly_identity"`
	CommandJSON      struct {
		Version string `json:"version"`
		Invalid string `json:"invalid"`
	} `json:"command_json"`
	InputHex string `json:"input_hex"`
}

type nativeMDSCommandReceipt struct {
	Source        string          `json:"source_commit"`
	Token         string          `json:"token"`
	RequestID     int64           `json:"request_id"`
	FSID          string          `json:"fsid"`
	FSCID         int32           `json:"fscid"`
	FSName        string          `json:"fs_name"`
	MDSGID        uint64          `json:"mds_gid"`
	Identity      string          `json:"identity"`
	CommandJSON   string          `json:"command_json"`
	InputHex      string          `json:"input_hex"`
	Code          int32           `json:"code"`
	DataHex       string          `json:"data_hex"`
	Status        string          `json:"status"`
	StatusUTF8Hex string          `json:"status_utf8_hex"`
	GlobalID      uint64          `json:"native_global_id"`
	Complete      bool            `json:"complete"`
	Process       json.RawMessage `json:"native_process,omitempty"`
	Error         string          `json:"error,omitempty"`
}

func mdsCommandNative(ctx context.Context, dir string, scope nativeMDSCommands, action string) (nativeMDSCommandReceipt, error) {
	ctx, stop := context.WithTimeout(ctx, 25*time.Second)
	defer stop()
	var result nativeMDSCommandReceipt
	path := filepath.Join(dir, "mds-commands-native-result.json")
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return result, err
	}
	if err := testcluster.RequestControl(ctx, dir, "mds-commands-native", "mds-commands-native-completed", scope.Token, action); err != nil {
		return result, err
	}
	if err := readMDSFreshJSON(path, &result); err != nil {
		return result, err
	}
	identity, command := scope.Identity, scope.CommandJSON.Version
	if action == "readonly-version" {
		identity = scope.ReadonlyIdentity
	}
	if action == "invalid" {
		command = scope.CommandJSON.Invalid
	}
	status, err := hex.DecodeString(result.StatusUTF8Hex)
	if err != nil || string(status) != result.Status || result.Source == "" || result.Source != scope.Source || result.Token != scope.Token || result.RequestID <= 0 || result.FSID != scope.FSID || result.FSCID != scope.FSCID || result.FSName != scope.FSName || result.MDSGID != scope.MDSGID || result.Identity != identity || result.CommandJSON != command || result.InputHex != scope.InputHex || result.GlobalID == 0 || !result.Complete {
		return result, errors.New("native MDS command receipt scope, raw command or status differs")
	}
	if _, err := hex.DecodeString(result.DataHex); err != nil {
		return result, errors.New("native MDS command output is not bounded hex")
	}
	return result, nil
}

type nativeMDSCommandSessions struct {
	nativeMDSFreshSessions
	GlobalIDs  []uint64 `json:"expected_global_ids"`
	PresentIDs []uint64 `json:"present_global_ids"`
}

func mdsCommandSessions(ctx context.Context, dir string, scope nativeMDSCommands, full, readonly uint64) (nativeMDSCommandSessions, error) {
	var result nativeMDSCommandSessions
	path := filepath.Join(dir, "mds-fresh-session-result.json")
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return result, err
	}
	if err := testcluster.RequestControl(ctx, dir, "mds-fresh-observe", "mds-fresh-observed", scope.Token, strconv.FormatUint(full, 10), strconv.FormatUint(readonly, 10)); err != nil {
		return result, err
	}
	if err := readMDSFreshJSON(path, &result); err != nil {
		return result, err
	}
	if result.Source == "" || result.Source != scope.Source || result.Token != scope.Token || result.RequestID <= 0 || result.FSID != scope.FSID || result.FSCID != scope.FSCID || result.FSName != scope.FSName || result.MDSGID != scope.MDSGID || result.Rank != 0 || result.GlobalID != full || result.Present || !reflect.DeepEqual(result.GlobalIDs, []uint64{full, readonly}) || len(result.PresentIDs) != 0 {
		return result, errors.New("native MDS session absence receipt scope or bound identities differ")
	}
	var sessions []struct{ ID uint64 }
	if err := json.Unmarshal(result.Sessions, &sessions); err != nil || len(sessions) > 1024 {
		return result, errors.New("native MDS command session listing is invalid")
	}
	for _, s := range sessions {
		if s.ID == full || s.ID == readonly {
			return result, errors.New("MDS command client acquired a CephFS session")
		}
	}
	return result, nil
}

type mdsCommandDials struct {
	MDS, OSD atomic.Uint32
	mu       sync.Mutex
	relays   []*testcluster.StreamRelay
}

func (d *mdsCommandDials) latest(t *testing.T) *testcluster.StreamRelay {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.relays) == 0 {
		t.Fatal("MDS relay was not installed")
	}
	return d.relays[len(d.relays)-1]
}

// mdsCommandClient dials an MDS-only client whose MDS connections pass through
// counted, closable stream relays. configure may adjust options (for example
// EnableCephFS) before Dial; the dial wrapper and limits are fixed here.
func mdsCommandClient(t *testing.T, ctx context.Context, identity, keyPath, endpoint string, enabled bool, configure ...func(*control.Options)) (*control.Client, *mdsCommandDials) {
	t.Helper()
	options := integrationOptions(t)
	encoded, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatal("read dedicated command credential", err)
	}
	private, err := cephx.ParseKey(strings.TrimSpace(string(encoded)))
	want, profileErr := mdsFreshExpectedKeyType(nativeProfile().KeyType)
	if err != nil || profileErr != nil || private.Type() != want {
		t.Fatal("dedicated command credential does not match selected key profile")
	}
	options.Key, err = ceph.ParseKey(strings.TrimSpace(string(encoded)))
	if err != nil {
		t.Fatal(err)
	}
	options.Identity, options.EnableMDS, options.MaxMDSConnections = identity, enabled, 1
	options.EnableOSD, options.EnableMDSMaps = false, false
	options.KeepaliveInterval, options.KeepaliveTimeout = time.Hour, 2*time.Hour
	options.ConnectTimeout = 5 * time.Second
	options.MaxFrameSize = 1 << 20
	for _, f := range configure {
		f(&options)
	}
	dials := &mdsCommandDials{}
	dial := options.DialContext
	options.DialContext = func(call context.Context, network, address string) (net.Conn, error) {
		_, role, _ := testcluster.SplitPeer(address)
		if strings.HasPrefix(role, "osd.") {
			dials.OSD.Add(1)
			return nil, errors.New("MDS-only acceptance attempted an OSD connection")
		}
		if address != endpoint {
			return dial(call, network, address)
		}
		dials.MDS.Add(1)
		remote, err := dial(call, network, address)
		if err != nil {
			return nil, err
		}
		relay := testcluster.NewStreamRelay(remote)
		dials.mu.Lock()
		dials.relays = append(dials.relays, relay)
		dials.mu.Unlock()
		return relay, nil
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal("authenticate MDS-only command client", err)
	}
	t.Cleanup(func() {
		_ = c.Close()
		dials.mu.Lock()
		defer dials.mu.Unlock()
		for _, relay := range dials.relays {
			_ = relay.Close()
			relay.Wait()
		}
	})
	return c, dials
}

type mdsCommandCase struct {
	Name                                string               `json:"name"`
	Command                             ceph.Command         `json:"command"`
	Result                              mds.CommandResult    `json:"result"`
	Error                               string               `json:"error,omitempty"`
	Before, After                       *control.TicketState `json:",omitempty"`
	WriteChunksBefore, WriteChunksAfter uint64               `json:",omitempty"`
}

// TestCephMDSCommandsIntegration accepts raw MDS MCommand through an explicit
// mds.Target against a live Tentacle MDS, compared with native libcephfs
// mds_command on the same daemon GID: raw output, status bytes and the signed
// code must match. The command identity holds `mds allow *` because
// MDSDaemon::handle_command requires MDSAuthCaps::allow_all; no filesystem
// isolation is claimed, and ServerIdent proves the rank, not the daemon GID:
// another rank or address nonce at the active MDS endpoint is refused by the
// handshake with the live daemon, before any command. A
// command cancelled or closed after transmission reports OutcomeUnknownError
// without redial or replay; output equality does not prove the input reached
// the daemon.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_commands=1
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_commands=1
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCommandsIntegration(t *testing.T) {
	sc := &mdsCommandsScenario{}

	if nativeProfile().MDSCommands != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_COMMANDS=1 for owned raw MDS command acceptance")
	}
	sc.dir = os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if sc.dir == "" || !nativeProfile().freshLegacyMDS() {
		t.Fatal("MDS-only command acceptance requires its owned legacy/no-HASHPSPOOL fixture")
	}
	var cancel context.CancelFunc
	sc.ctx, cancel = context.WithTimeout(context.Background(), 120*time.Second)
	t.Cleanup(cancel)

	if err := readMDSFreshJSON(filepath.Join(sc.dir, "mds-commands-oracle.json"), &sc.scope); err != nil {
		t.Fatal(err)
	}
	if err := readMDSFreshJSON(filepath.Join(sc.dir, "mds-fresh-oracle.json"), &sc.fresh); err != nil {
		t.Fatal(err)
	}
	if !sc.fresh.matchesSources(t, sc.scope.Source) || sc.scope.Token != sc.fresh.Token || sc.scope.FSID != os.Getenv("CEPH_MSGR_FSID") || sc.scope.FSID != sc.fresh.FSID || sc.scope.FSCID != sc.fresh.FSCID || sc.scope.FSName != sc.fresh.FSName || sc.scope.MDSGID != sc.fresh.MDS.GID || sc.fresh.MDS.Rank != 0 || sc.fresh.MDS.State != "up:active" || sc.scope.Identity != "client.mds-commands-"+sc.scope.Token || sc.scope.Identity != os.Getenv("CEPH_MSGR_MDS_COMMANDS_IDENTITY") || sc.scope.ReadonlyIdentity != sc.fresh.ClientIdentity || sc.scope.ReadonlyIdentity != os.Getenv("CEPH_MSGR_MDS_FRESH_IDENTITY") {
		t.Fatal("owned MDS command and active-daemon oracle identities differ")
	}
	var err error
	sc.input, err = hex.DecodeString(sc.scope.InputHex)
	if err != nil || !bytes.Equal(sc.input, []byte{0, 255, 'm', 'd', 's', 0}) || !json.Valid([]byte(sc.scope.CommandJSON.Version)) || !json.Valid([]byte(sc.scope.CommandJSON.Invalid)) {
		t.Fatal("fixed native command/input oracle differs")
	}
	sc.target = mds.Target{FilesystemID: sc.scope.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", sc.fresh.MDS.Endpoint, sc.fresh.MDS.Nonce)}
	sc.full, sc.fullDials = mdsCommandClient(t, sc.ctx, sc.scope.Identity, os.Getenv("CEPH_MSGR_MDS_COMMANDS_KEY_FILE"), sc.fresh.MDS.Endpoint, true)
	sc.readonly, sc.readDials = mdsCommandClient(t, sc.ctx, sc.scope.ReadonlyIdentity, os.Getenv("CEPH_MSGR_MDS_FRESH_KEY_FILE"), sc.fresh.MDS.Endpoint, true)
	sc.fullID, sc.readID = sc.full.Snapshot().GlobalID, sc.readonly.Snapshot().GlobalID
	if sc.fullID == 0 || sc.readID == 0 || sc.fullID == sc.readID {
		t.Fatal("independent command clients did not retain distinct authenticated identities")
	}
	sc.connection, err = mds.Open(sc.ctx, sc.full, sc.target)
	if err != nil {
		t.Fatal(err)
	}
	sc.roConnection, err = mds.Open(sc.ctx, sc.readonly, sc.target)
	if err != nil {
		t.Fatal(err)
	}

	sc.natives = map[string]nativeMDSCommandReceipt{}

	sc.closedHandles = uint32(0)
	t.Cleanup(func() {
		if sc.connection != nil {
			_ = sc.connection.Close()
		}
		_ = sc.roConnection.Close()
		data, err := json.Marshal(struct {
			Scope                                                      nativeMDSCommands `json:"scope"`
			Target                                                     mds.Target        `json:"target"`
			FullGlobalID, ReadonlyGlobalID                             uint64
			Native                                                     map[string]nativeMDSCommandReceipt `json:"native"`
			Before, After                                              nativeMDSCommandSessions
			Cases                                                      []mdsCommandCase `json:"cases"`
			FullMDSDials, ReadonlyMDSDials, OSDDials, ExplicitlyClosed uint32
		}{sc.scope, sc.target, sc.fullID, sc.readID, sc.natives, sc.before, sc.after, sc.cases, sc.fullDials.MDS.Load(), sc.readDials.MDS.Load(), sc.fullDials.OSD.Load() + sc.readDials.OSD.Load(), sc.closedHandles})
		if err == nil && len(data) > 4<<20 {
			err = errors.New("MDS command evidence exceeds bound")
		}
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(sc.dir, "mds-commands-results.json"), data)
		}
		if err != nil {
			t.Error("preserve MDS command public evidence", err)
		}
	})
	sc.version = ceph.Command{JSON: []byte(sc.scope.CommandJSON.Version), Input: sc.input}
	sc.invalid = ceph.Command{JSON: []byte(sc.scope.CommandJSON.Invalid), Input: sc.input}
	for _, action := range []string{"version", "invalid", "readonly-version"} {
		native, e := mdsCommandNative(sc.ctx, sc.dir, sc.scope, action)
		sc.natives[action] = native
		if e != nil {
			t.Fatal(action, e)
		}
		if native.GlobalID == sc.fullID || native.GlobalID == sc.readID {
			t.Fatal("native command oracle reused a Go client identity")
		}
	}
	sc.before, err = mdsCommandSessions(sc.ctx, sc.dir, sc.scope, sc.fullID, sc.readID)
	if err != nil {
		t.Fatal("native session absence before commands", err)
	}

	if !t.Run("native_version_raw_bytes", sc.nativeVersionRawBytes) {
		return
	}
	if !t.Run("signed_unknown_prefix", sc.signedUnknownPrefix) {
		return
	}
	if !t.Run("readonly_permission_denial", sc.readonlyPermissionDenial) {
		return
	}
	if !t.Run("concurrent_transactions_and_raw_outputs", sc.concurrentTransactionsAndRawOutputs) {
		return
	}
	if !t.Run("target_cache_limits_and_disabled_admission", sc.targetCacheLimitsAndDisabledAdmission) {
		return
	}
	if !t.Run("live_daemon_identity_refuses_another_rank_or_incarnation", sc.liveDaemonIdentityRefusesAnotherRankOrIncarnation) {
		return
	}
	if !t.Run("precanceled_command_has_no_submission", sc.precanceledCommandHasNoSubmission) {
		return
	}
	if !t.Run("scheduled_mds_ticket_renewal_and_explicit_new_connection", sc.scheduledMDSTicketRenewalAndExplicitNewConnection) {
		return
	}

	for _, closeHandle := range []bool{false, true} {
		name := "sent_cancel_preserves_unknown_submission"
		if closeHandle {
			name = "sent_close_preserves_unknown_submission"
		}
		if !t.Run(name, func(t *testing.T) {
			relay := sc.fullDials.latest(t)
			writes := relay.WriteChunks.Load()
			relay.ArmReadPause()
			dials := sc.fullDials.MDS.Load()
			call, stop := context.WithCancel(sc.ctx)
			defer stop()
			done := make(chan struct {
				reply mds.CommandResult
				err   error
			}, 1)
			go func() {
				r, e := sc.connection.Command(call, sc.version)
				done <- struct {
					reply mds.CommandResult
					err   error
				}{r, e}
			}()
			select {
			case <-relay.ReadBlocked:
			case got := <-done:
				t.Fatal("command ended before receive withholding", got.err)
			case <-sc.ctx.Done():
				t.Fatal("MDS receive withholding did not activate", sc.ctx.Err())
			}
			// The receive gate may catch an earlier transport ACK or a peer
			// keepalive. Independently require outgoing command bytes before
			// canceling; the gate alone cannot establish a started submission.
			progress := time.NewTicker(time.Millisecond)
			defer progress.Stop()
			for relay.WriteChunks.Load() == writes {
				select {
				case <-progress.C:
				case <-sc.ctx.Done():
					t.Fatal("MDS command did not reach the outgoing relay", sc.ctx.Err())
				}
			}
			if closeHandle {
				_ = sc.connection.Close()
				sc.closedHandles++
			} else {
				stop()
			}
			var got struct {
				reply mds.CommandResult
				err   error
			}
			select {
			case got = <-done:
			case <-sc.ctx.Done():
				t.Fatal("uncertain call did not finish", sc.ctx.Err())
			}
			var unknown *messenger.OutcomeUnknownError
			want := error(context.Canceled)
			if closeHandle {
				want = messenger.ErrClosed
			}
			s := got.reply.Submission
			if !errors.As(got.err, &unknown) || !errors.Is(got.err, want) || s.Transaction <= sc.baseline.Submission.Transaction || s.GlobalID != sc.fullID || s.ConnectionGeneration != sc.baseline.Submission.ConnectionGeneration || s.Target != sc.target || len(got.reply.Data) != 0 || sc.fullDials.MDS.Load() != dials {
				t.Fatal("uncertain command lost original identity or redialed", got.err)
			}
			sc.cases = append(sc.cases, mdsCommandCase{Name: name, Command: sc.version, Result: got.reply, Error: got.err.Error(), WriteChunksBefore: writes, WriteChunksAfter: relay.WriteChunks.Load()})
			sc.uncertain = got.reply
			_ = sc.connection.Close()
			_ = relay.Close()
			relay.Wait()
			select {
			case <-sc.connection.Done():
			case <-sc.ctx.Done():
				t.Fatal("closed MDS handle did not become terminal")
			}
			if sc.fullDials.MDS.Load() != dials {
				t.Fatal("terminal MDS connection reconnected automatically")
			}
			if !closeHandle {
				sc.closedHandles++
				var e error
				sc.connection, e = mds.Open(sc.ctx, sc.full, sc.target)
				if e != nil {
					t.Fatal(e)
				}
				sc.baseline, e = sc.connection.Command(sc.ctx, sc.version)
				sc.check(t, "explicit-after-cancel", sc.baseline, e, sc.version, sc.natives["version"], sc.fullID)
				if sc.baseline.Submission.ConnectionGeneration <= s.ConnectionGeneration || sc.baseline.Submission.Transaction <= s.Transaction {
					t.Fatal("caller-selected new connection reused unknown identity")
				}
			}
		}) {
			return
		}
	}
	if !t.Run("closed_local_refusal_and_explicit_new_connection", sc.closedLocalRefusalAndExplicitNewConnection) {
		return
	}
	t.Run("native_session_absence_and_no_osd_connections", sc.nativeSessionAbsenceAndNoOSDConnections)
	if t.Failed() {
		return
	}
	// Last, because the fixture's only MDS is stopped and stays stopped. A
	// command to it has one of two classifications, decided only by whether
	// the client's session had already recorded the end of its connection.
	// One session is put on each side on purpose; neither is awaited by time.
	t.Run("stopped_daemon_is_known_unsent_after_the_session_ended_and_unknown_before", sc.stoppedDaemonIsKnownUnsentAfterTheSessionEndedAndUnknownBefore)
}

type mdsCommandsScenario struct {
	dir           string
	ctx           context.Context
	scope         nativeMDSCommands
	fresh         nativeMDSFresh
	input         []byte
	target        mds.Target
	full          *control.Client
	fullDials     *mdsCommandDials
	readonly      *control.Client
	readDials     *mdsCommandDials
	fullID        uint64
	readID        uint64
	connection    *mds.Connection
	roConnection  *mds.Connection
	cases         []mdsCommandCase
	natives       map[string]nativeMDSCommandReceipt
	before        nativeMDSCommandSessions
	after         nativeMDSCommandSessions
	baseline      mds.CommandResult
	closedHandles uint32
	version       ceph.Command
	invalid       ceph.Command
	uncertain     mds.CommandResult
}

func (sc *mdsCommandsScenario) check(t *testing.T, name string, result mds.CommandResult, callErr error, command ceph.Command, native nativeMDSCommandReceipt, gid uint64) {
	t.Helper()
	data, _ := hex.DecodeString(native.DataHex)
	status, _ := hex.DecodeString(native.StatusUTF8Hex)
	var server *ceph.CommandError
	var unknown *messenger.OutcomeUnknownError
	var rejection *ceph.AuthenticationError
	if result.Code != native.Code || !bytes.Equal(result.Data, data) || !bytes.Equal([]byte(result.Message), status) || result.Submission.Transaction == 0 || result.Submission.GlobalID != gid || result.Submission.ConnectionGeneration == 0 || result.Submission.Target != sc.target || errors.As(callErr, &unknown) || errors.As(callErr, &rejection) || native.Code >= 0 && callErr != nil || native.Code < 0 && (!errors.As(callErr, &server) || server.Code != native.Code || server.Message != result.Message) {
		t.Fatalf("MDS raw result/identity differs from native: code=%d bytes=%d tid=%d error=%v", result.Code, len(result.Data), result.Submission.Transaction, callErr)
	}
	entry := mdsCommandCase{Name: name, Command: command, Result: result}
	if callErr != nil {
		entry.Error = callErr.Error()
	}
	sc.cases = append(sc.cases, entry)
}

func (sc *mdsCommandsScenario) nativeVersionRawBytes(t *testing.T) {
	if sc.natives["version"].Code != 0 {
		t.Fatal("native version failed", sc.natives["version"].Code)
	}
	var e error
	sc.baseline, e = sc.connection.Command(sc.ctx, sc.version)
	sc.check(t, "version", sc.baseline, e, sc.version, sc.natives["version"], sc.fullID)
}

func (sc *mdsCommandsScenario) signedUnknownPrefix(t *testing.T) {
	if sc.natives["invalid"].Code >= 0 {
		t.Fatal("native unknown command unexpectedly succeeded")
	}
	r, e := sc.connection.Command(sc.ctx, sc.invalid)
	sc.check(t, "invalid", r, e, sc.invalid, sc.natives["invalid"], sc.fullID)
}

func (sc *mdsCommandsScenario) readonlyPermissionDenial(t *testing.T) {
	if sc.natives["readonly-version"].Code != -13 {
		t.Fatal("native read-only command did not return EACCES")
	}
	r, e := sc.roConnection.Command(sc.ctx, sc.version)
	sc.check(t, "readonly", r, e, sc.version, sc.natives["readonly-version"], sc.readID)
}

func (sc *mdsCommandsScenario) concurrentTransactionsAndRawOutputs(t *testing.T) {
	type result struct {
		command ceph.Command
		native  nativeMDSCommandReceipt
		reply   mds.CommandResult
		err     error
	}
	done := make(chan result, 8)
	for i := 0; i < cap(done); i++ {
		go func(i int) {
			command, native := sc.version, sc.natives["version"]
			if i%2 != 0 {
				command, native = sc.invalid, sc.natives["invalid"]
			}
			r, e := sc.connection.Command(sc.ctx, command)
			done <- result{command, native, r, e}
		}(i)
	}
	seen := map[uint64]bool{}
	for range cap(done) {
		select {
		case got := <-done:
			sc.check(t, "concurrent", got.reply, got.err, got.command, got.native, sc.fullID)
			s := got.reply.Submission
			if seen[s.Transaction] || s.ConnectionGeneration != sc.baseline.Submission.ConnectionGeneration {
				t.Fatal("concurrent reply reused identity")
			}
			seen[s.Transaction] = true
		case <-sc.ctx.Done():
			t.Fatal("concurrent MDS commands did not finish", sc.ctx.Err())
		}
	}
}

func (sc *mdsCommandsScenario) targetCacheLimitsAndDisabledAdmission(t *testing.T) {
	dials := sc.fullDials.MDS.Load()
	same := sc.target
	same.Address = strings.TrimPrefix(sc.target.Address, "v2:")
	cached, e := mds.Open(sc.ctx, sc.full, same)
	if e != nil || cached != sc.connection {
		t.Fatal("equivalent exact target did not reuse handle", e)
	}
	wrong := sc.target
	wrong.Address = fmt.Sprintf("v2:%s/%d", sc.fresh.MDS.Endpoint, sc.fresh.MDS.Nonce^1)
	if _, e := mds.Open(sc.ctx, sc.full, wrong); !errors.Is(e, mds.ErrTargetChanged) {
		t.Fatal("different target replaced cached handle", e)
	}
	// Every MDS connection of a client presents its one address, so a
	// second handle at the MDS address is refused before the handle limit.
	shared := sc.target
	shared.Rank++
	if _, e := mds.Open(sc.ctx, sc.full, shared); !errors.Is(e, mds.ErrAddressInUse) {
		t.Fatal("second handle at one MDS address admitted", e)
	}
	limited := shared
	limited.Address = fmt.Sprintf("v2:%s/%d", sc.fresh.MDS.Endpoint, sc.fresh.MDS.Nonce^2)
	if _, e := mds.Open(sc.ctx, sc.full, limited); !errors.Is(e, mds.ErrConnectionLimit) {
		t.Fatal("MDS handle limit not enforced", e)
	}
	for _, bad := range []mds.Target{{FilesystemID: -1, Rank: 0, Address: sc.target.Address}, {FilesystemID: sc.scope.FSCID, Rank: -1, Address: sc.target.Address}, {FilesystemID: sc.scope.FSCID, Rank: 0, Address: sc.fresh.MDS.Endpoint}} {
		if _, e := mds.Open(sc.ctx, sc.full, bad); e == nil {
			t.Fatal("malformed target admitted")
		}
	}
	if sc.fullDials.MDS.Load() != dials {
		t.Fatal("rejected target reached the network")
	}
	disabled, stats := mdsCommandClient(t, sc.ctx, sc.scope.Identity, os.Getenv("CEPH_MSGR_MDS_COMMANDS_KEY_FILE"), sc.fresh.MDS.Endpoint, false)
	if _, e := mds.Open(sc.ctx, disabled, sc.target); !errors.Is(e, mds.ErrDisabled) || stats.MDS.Load() != 0 || stats.OSD.Load() != 0 {
		t.Fatal("disabled MDS admitted a network attempt", e)
	}
	_ = disabled.Close()
}

func (sc *mdsCommandsScenario) liveDaemonIdentityRefusesAnotherRankOrIncarnation(t *testing.T) {
	// The refusals above are the client's handle cache, before the
	// network. These targets name the active MDS's endpoint with another
	// identity on a client of their own, so only the handshake with the
	// live daemon can refuse them: the client compares the daemon's
	// SERVER_IDENT entity (mds.<rank>, pinned mds/MDSRank.cc set_myname)
	// with the target rank, and the daemon refuses a CLIENT_IDENT whose
	// target address (with nonce) is not its own (pinned
	// msg/async/ProtocolV2.cc handle_client_ident). Neither yields a
	// handle, so no command can be submitted.
	//
	// Each target has a client of its own. A refused rank completes
	// the daemon's side of the handshake, so the MDS registers a
	// stateful session for that client's address; the next connection
	// of the same client is matched to that session (ProtocolV2.cc
	// handle_existing_connection), and one opened right after the
	// refusal was observed to be closed during identification, while
	// one opened three seconds later was admitted.
	// That client is therefore not reused; the incarnation client, whose
	// refusal the daemon makes before any registration, is.
	key := os.Getenv("CEPH_MSGR_MDS_COMMANDS_KEY_FILE")
	otherRank := sc.target
	otherRank.Rank++
	otherNonce := sc.target
	otherNonce.Address = otherIncarnation(t, sc.target.Address)
	probes := map[string]*control.Client{}
	for _, tc := range []struct {
		name    string
		target  mds.Target
		refused func(error) bool
	}{
		{"another rank", otherRank, func(err error) bool { return errors.Is(err, messenger.ErrPeerIdentity) }},
		{"another incarnation", otherNonce, func(error) bool { return true }},
	} {
		probe, dials := mdsCommandClient(t, sc.ctx, sc.scope.Identity, key, sc.fresh.MDS.Endpoint, true)
		if id := probe.Snapshot().GlobalID; id == 0 || id == sc.fullID || id == sc.readID {
			t.Fatal("identity probe client did not authenticate as its own client")
		}
		probes[tc.name] = probe
		handle, e := mds.Open(sc.ctx, probe, tc.target)
		if e == nil {
			_ = handle.Close()
			t.Fatalf("%s at the active MDS endpoint was admitted as %+v", tc.name, tc.target)
		}
		if !refusedBeforeSubmission(e) || !tc.refused(e) {
			t.Fatalf("%s was not refused by the identity check before submission: %v", tc.name, e)
		}
		if dials.MDS.Load() != 1 || dials.OSD.Load() != 0 {
			t.Fatal(tc.name, "was not dialed exactly once at its own endpoint", dials.MDS.Load(), dials.OSD.Load())
		}
		t.Logf("%s at the active MDS endpoint: refused during the handshake: %v", tc.name, e)
	}
	// The refusal reserved no slot of the one-handle limit: the exact
	// target opens on the same client and matches the native reply.
	probe := probes["another incarnation"]
	handle, e := mds.Open(sc.ctx, probe, sc.target)
	if e != nil {
		t.Fatal("the exact target did not open after the incarnation refusal", e)
	}
	defer cleanuptest.Close(handle)
	r, e := handle.Command(sc.ctx, sc.version)
	sc.check(t, "identity-probe-exact", r, e, sc.version, sc.natives["version"], probe.Snapshot().GlobalID)
}

func (sc *mdsCommandsScenario) precanceledCommandHasNoSubmission(t *testing.T) {
	prior, e := sc.connection.Command(sc.ctx, sc.version)
	sc.check(t, "before-precancel", prior, e, sc.version, sc.natives["version"], sc.fullID)
	// An ACK of the prior reply can still write transport bytes.
	// Check only the command submission and transaction sequence.
	call, stop := context.WithCancel(sc.ctx)
	stop()
	r, e := sc.connection.Command(call, sc.version)
	var unknown *messenger.OutcomeUnknownError
	if !errors.Is(e, context.Canceled) || errors.As(e, &unknown) || r.Submission != (mds.CommandSubmission{}) {
		t.Fatal("unexpected pre-cancel outcome or submission", e)
	}
	next, e := sc.connection.Command(sc.ctx, sc.version)
	sc.check(t, "after-precancel", next, e, sc.version, sc.natives["version"], sc.fullID)
	if next.Submission.Transaction != prior.Submission.Transaction+1 {
		t.Fatal("pre-cancel consumed transaction identity")
	}
}

func (sc *mdsCommandsScenario) scheduledMDSTicketRenewalAndExplicitNewConnection(t *testing.T) {
	previous := sc.full.Snapshot()
	if previous.MDSTicket.Expires.IsZero() || previous.MDSTicket.RenewAfter.IsZero() {
		t.Fatal("MDS service ticket scheduling metadata missing")
	}
	deadline := time.Now().Add(25 * time.Second)
	if previous.MDSTicket.Expires.Before(deadline) {
		deadline = previous.MDSTicket.Expires
	}
	wait, stop := context.WithDeadline(sc.ctx, deadline)
	defer stop()
	renewed := waitClientState(t, sc.full, wait, func(s control.State) bool {
		return s.GlobalID == sc.fullID && s.MDSTicket.Expires.After(previous.MDSTicket.Expires)
	})
	if !time.Now().Before(previous.MDSTicket.Expires) || renewed.AuthRejection != nil {
		t.Fatal("MDS ticket did not renew before prior expiry")
	}
	old, e := sc.connection.Command(sc.ctx, sc.version)
	sc.check(t, "renewed-existing", old, e, sc.version, sc.natives["version"], sc.fullID)
	sc.cases[len(sc.cases)-1].Before = &previous.MDSTicket
	sc.cases[len(sc.cases)-1].After = &renewed.MDSTicket
	_ = sc.connection.Close()
	sc.closedHandles++
	sc.connection, e = mds.Open(sc.ctx, sc.full, sc.target)
	if e != nil {
		t.Fatal("explicit new connection with renewed MDS ticket", e)
	}
	r, e := sc.connection.Command(sc.ctx, sc.version)
	sc.check(t, "renewed-fresh", r, e, sc.version, sc.natives["version"], sc.fullID)
	if r.Submission.ConnectionGeneration <= old.Submission.ConnectionGeneration || r.Submission.Transaction <= old.Submission.Transaction {
		t.Fatal("renewal/new connection reused submission identity")
	}
	sc.baseline = r
}

func (sc *mdsCommandsScenario) closedLocalRefusalAndExplicitNewConnection(t *testing.T) {
	r, e := sc.connection.Command(sc.ctx, sc.version)
	var unknown *messenger.OutcomeUnknownError
	if !errors.Is(e, messenger.ErrClosed) || errors.As(e, &unknown) || r.Submission != (mds.CommandSubmission{}) {
		t.Fatal("closed handle submitted another command", e)
	}
	sc.connection, e = mds.Open(sc.ctx, sc.full, sc.target)
	if e != nil {
		t.Fatal(e)
	}
	r, e = sc.connection.Command(sc.ctx, sc.version)
	sc.check(t, "explicit-after-close", r, e, sc.version, sc.natives["version"], sc.fullID)
	if r.Submission.Transaction <= sc.uncertain.Submission.Transaction || r.Submission.ConnectionGeneration <= sc.uncertain.Submission.ConnectionGeneration {
		t.Fatal("fresh caller-selected command reused unknown identity")
	}
}

func (sc *mdsCommandsScenario) nativeSessionAbsenceAndNoOSDConnections(t *testing.T) {
	var err error
	sc.after, err = mdsCommandSessions(sc.ctx, sc.dir, sc.scope, sc.fullID, sc.readID)
	if err != nil {
		t.Fatal("native session absence after commands", err)
	}
	if sc.after.RequestID <= sc.before.RequestID || sc.fullDials.OSD.Load() != 0 || sc.readDials.OSD.Load() != 0 || sc.fullDials.MDS.Load() != 4 || sc.readDials.MDS.Load() != 1 || sc.full.Snapshot().GlobalID != sc.fullID || sc.readonly.Snapshot().GlobalID != sc.readID {
		t.Fatal("command lifecycle changed native session scope or routed to OSD")
	}
}

func (sc *mdsCommandsScenario) stoppedDaemonIsKnownUnsentAfterTheSessionEndedAndUnknownBefore(t *testing.T) {
	open := func(configure func(*control.Options)) (*commandHold, *mds.Connection) {
		t.Helper()
		hold := newCommandHold(4096, daemonEndpoint(sc.target.Address))
		// No relay endpoint: the hold is the only wrapper of the MDS
		// connection.
		client, _ := mdsCommandClient(t, sc.ctx, sc.scope.Identity, os.Getenv("CEPH_MSGR_MDS_COMMANDS_KEY_FILE"), "", true, func(options *control.Options) {
			options.DialContext = hold.dialer(options.DialContext)
			configure(options)
		})
		handle, err := mds.Open(sc.ctx, client, sc.target)
		if err != nil {
			t.Fatal(err)
		}
		if r, e := handle.Command(sc.ctx, sc.version); e != nil || r.Code != 0 || len(r.Data) == 0 {
			t.Fatal("command before the stop", e)
		}
		if dials, large, _ := hold.counts(); dials != 1 || large != 0 {
			t.Fatal("the MDS connection was not observed, or a write before the stop reached the padded size", dials, large)
		}
		return hold, handle
	}
	// The helper's keepalive of an hour never probes on either side. On
	// the ended side that leaves the transport as the only source of
	// the session's terminal cause: a keepalive loop beside the reader
	// could otherwise end the session first, after the connection had
	// already returned its error. Should the stop not end the
	// connection, the test's deadline reports it. unaware: everything
	// the client would receive is parked from before the stop, the end
	// of the peer included.
	endedHold, ended := open(func(*control.Options) {})
	unawareHold, unaware := open(func(*control.Options) {})
	unawareHold.holdNow()
	if err := testcluster.ControlDaemon(sc.ctx, sc.dir, "stop", "mds", sc.fresh.MDS.Name); err != nil {
		t.Fatal("stop the owned MDS", err)
	}
	for name, done := range map[string]<-chan struct{}{"handle": ended.Done(), "connection": endedHold.closed} {
		select {
		case <-done:
		case <-sc.ctx.Done():
			t.Fatal("the "+name+" of the stopped MDS never ended", sc.ctx.Err())
		}
	}
	// The errors the transport of the ended session was lost with, as
	// its connection returned them before the client closed it.
	loss := endedHold.transportLoss()
	if len(loss) == 0 {
		t.Fatal("the session of the stopped MDS ended although its connection returned no error")
	}
	t.Logf("the ended session's connection to the stopped MDS was lost with: %v", loss)
	for round := 0; round < 2; round++ {
		r, e := ended.Command(sc.ctx, sc.version)
		if !knownUnsent(r.Result, e) || errors.Is(e, messenger.ErrClosed) || r.Submission != (mds.CommandSubmission{}) {
			t.Fatalf("a command after its session had ended was not a known-unsent refusal: %+v %v", r.Submission, e)
		}
		if !endedWithSessionCause(e, loss) {
			t.Fatalf("a command after its session had ended lost the session's terminal cause %v: %v", loss, e)
		}
		if round == 0 {
			t.Log("command on the ended session of the stopped MDS: known unsent:", e)
			sc.cases = append(sc.cases, mdsCommandCase{Name: "stopped-daemon-ended-session", Command: sc.version, Result: r, Error: e.Error()})
		}
	}
	type outcome struct {
		result mds.CommandResult
		err    error
	}
	// A little over 8 KiB fits the socket buffer of a peer that is gone.
	padded := ceph.Command{JSON: append(append([]byte(nil), sc.version.JSON...), strings.Repeat(" ", 8<<10)...)}
	finished := make(chan outcome, 1)
	go func() {
		r, e := unaware.Command(sc.ctx, padded)
		finished <- outcome{r, e}
	}()
	// The padded command's local write returned, with or without an
	// error. Only then may the session learn that its peer is gone.
	var got *outcome
	select {
	case <-unawareHold.wrote:
	case early := <-finished:
		got = &early
	case <-sc.ctx.Done():
		t.Fatal("the command to the stopped MDS was never written", sc.ctx.Err())
	}
	unawareHold.releaseHeld()
	if got == nil {
		select {
		case late := <-finished:
			got = &late
		case <-sc.ctx.Done():
			t.Fatal("the command to the stopped MDS never ended", sc.ctx.Err())
		}
	}
	submission := got.result.Submission
	if _, large, _ := unawareHold.counts(); !unknownOutcome(got.result.Result, got.err) || errors.Is(got.err, messenger.ErrClosed) ||
		submission.Transaction == 0 || submission.Target != sc.target || large != 1 {
		t.Fatalf("a command admitted on a session unaware of the stop was not an unknown outcome with its transaction: %+v %v", submission, got.err)
	}
	t.Logf("command on the unaware session of the stopped MDS: unknown outcome, transaction %d: %v", submission.Transaction, got.err)
	sc.cases = append(sc.cases, mdsCommandCase{Name: "stopped-daemon-unaware-session-padded-version", Command: sc.version, Result: got.result, Error: got.err.Error()})
	// Neither handle recovers by itself or dials again.
	for _, handle := range []*mds.Connection{ended, unaware} {
		if r, e := handle.Command(sc.ctx, sc.version); !knownUnsent(r.Result, e) || r.Submission != (mds.CommandSubmission{}) {
			t.Fatalf("a failed MDS handle was not refused: %+v %v", r.Submission, e)
		}
	}
	for _, hold := range []*commandHold{endedHold, unawareHold} {
		if dials, _, _ := hold.counts(); dials != 1 {
			t.Fatal("a failed MDS handle dialed again", dials)
		}
	}
}
