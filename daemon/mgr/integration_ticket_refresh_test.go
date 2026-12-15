package mgr

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// generalSecretID is the all-ones secret ID: cephx_verify_authorizer looks
// its ticket up by the service's own keyring entry, not the rotating set.
const generalSecretID = ^uint64(0)

// forgedTicket returns a copy of retained whose MGR ticket the test sealed
// itself: a CLIENT ticket info for entity (client.<id>) and the retained
// global ID, created now and valid for validity, with caps "allow *" and a
// fresh session key of the retained session key's type, encrypted with
// sealing and presented under secretID. A native acceptor decrypts it with
// the key it looks up for secretID; the test never logs either key.
func forgedTicket(t *testing.T, retained principalTicket, entity string, sealing cephx.Key, secretID uint64, validity time.Duration) principalTicket {
	t.Helper()
	id, ok := strings.CutPrefix(entity, "client.")
	if !ok {
		t.Fatal("forged ticket entity", entity)
	}
	size := 16
	if retained.ticket.Key.Type() == cephx.AES256K {
		size = 32
	}
	secret := make([]byte, size)
	if _, err := rand.Read(secret); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	encoded := wire.Encoder{}
	encoded.U16(retained.ticket.Key.Type())
	encoded.U32(uint32(now.Unix()))
	encoded.U32(uint32(now.Nanosecond()))
	encoded.U16(uint16(size))
	encoded.Raw(secret)
	session, err := cephx.ParseKey(base64.StdEncoding.EncodeToString(encoded.Data))
	if err != nil {
		t.Fatal("forged session key", err)
	}
	expires := now.Add(validity)
	info := wire.Encoder{}
	info.U8(1) // CephXServiceTicketInfo
	info.U8(2) // AuthTicket
	info.U32(8)
	info.String(id)
	info.U64(retained.auth.GlobalID)
	info.U64(^uint64(0)) // retired auid
	info.U32(uint32(now.Unix()))
	info.U32(uint32(now.Nanosecond()))
	info.U32(uint32(expires.Unix()))
	info.U32(uint32(expires.Nanosecond()))
	info.U8(1) // AuthCapsInfo
	info.U8(0) // allow_all
	caps := wire.Encoder{}
	caps.String("allow *")
	info.Bytes(caps.Data)
	info.U32(0) // flags
	info.Raw(encoded.Data)
	blob, err := sealing.Seal(0x30, info.Data)
	if err != nil {
		t.Fatal("seal forged ticket", err)
	}
	auth := connect.CopyAuth(retained.auth)
	ticket := cephx.Ticket{Key: session, SecretID: secretID, Blob: blob, Expires: expires, RenewAfter: expires}
	auth.Tickets[ceph.EntityTypeMgr] = ticket
	return principalTicket{auth: auth, ticket: ticket}
}

// authRefusal is one authorizer refusal a stock MGR logged (control
// mgr-auth-log, integration/fixture/mgr_auth_log.go).
type authRefusal struct {
	Line     int    `json:"line"`
	Time     string `json:"time"`
	Process  int    `json:"process"`
	Kind     string `json:"kind"`
	Service  string `json:"service"`
	SecretID string `json:"secret_id"`
}

// stockAuthRefusals returns the authorizer refusals of the latest process
// of stock mgr.<name>, read from its own container log.
func stockAuthRefusals(t *testing.T, ctx context.Context, controlDir, label, name string) []authRefusal {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "mgr-auth-log", "mgr-auth-log-completed", label, name); err != nil {
		t.Fatal("stock MGR authorizer log", label, err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "mgr-auth-log.json"))
	var receipt struct {
		Label     string `json:"label"`
		Admitted  bool   `json:"admitted"`
		Processes []struct {
			Process int `json:"process"`
		} `json:"processes"`
		Events []authRefusal `json:"events"`
	}
	if err != nil || json.Unmarshal(data, &receipt) != nil || receipt.Label != label || !receipt.Admitted || len(receipt.Processes) == 0 {
		t.Fatal("stock MGR authorizer log receipt", label, err)
	}
	latest := receipt.Processes[len(receipt.Processes)-1].Process
	var out []authRefusal
	for _, e := range receipt.Events {
		if e.Process == latest {
			out = append(out, e)
		}
	}
	return out
}

// stockRefusalAfter returns the first refusal of kind for secretID logged
// after line, the last line of the same process read before a stock
// presentation started. Log order, not the log's millisecond timestamps,
// places it after the presentation's start.
func stockRefusalAfter(refusals []authRefusal, line int, kind string, secretID uint64) (authRefusal, bool) {
	for _, r := range refusals {
		if r.Line > line && r.Kind == kind && r.Service == "mgr" && r.SecretID == fmt.Sprint(secretID) {
			return r, true
		}
	}
	return authRefusal{}, false
}

// lastRefusalLine is the log line of the last refusal, or zero.
func lastRefusalLine(refusals []authRefusal) int {
	if len(refusals) == 0 {
		return 0
	}
	return refusals[len(refusals)-1].Line
}

// refreshCell holds the two Go MGR acceptors of the refresh experiment: one
// refreshing its rotating set with the cluster's service ticket TTL, one
// with a configured TTL that makes it refresh up to 30 s late.
type refreshCell struct {
	t          *testing.T
	ctx        context.Context
	controlDir string
	admin      *control.Client
	base       control.Options
	fresh      principalListener
	lagging    principalListener
	stock      wipeMgrDump
	step       int
}

// goVerdict presents authorizer to target and requires the verdict that
// target's own rotating set predicts: admission with secretID when it holds
// that ID, refusal as an unknown service secret ID (-EACCES to the client)
// when it does not. A change of the set's membership of the ID during the
// presentation is inconclusive and fails the test. It returns whether the
// ticket was admitted.
func (c *refreshCell) goVerdict(phase string, target principalListener, secretID uint64, authorizer *cephx.Authorizer) bool {
	c.t.Helper()
	held, ids := lifetimeHolds(target.daemon, secretID)
	admitted, refusal, clientErr := principalPresent(c.t, c.ctx, c.admin, target, phase+" "+target.name, authorizer)
	if after, afterIDs := lifetimeHolds(target.daemon, secretID); after != held {
		c.t.Fatalf("%s: inconclusive, %s's set changed during the presentation: %v -> %v", phase, target.name, ids, afterIDs)
	}
	if held {
		if refusal != nil {
			c.t.Fatalf("%s: %s refused secret ID %d, which its set %v holds: %+v, client %v", phase, target.name, secretID, ids, refusal, clientErr)
		}
		if admitted.SecretID != secretID || admitted.MgrGlobalID != target.daemon.Identity().GlobalID {
			c.t.Fatalf("%s: %s admitted %+v, want secret ID %d", phase, target.name, admitted, secretID)
		}
		c.t.Logf("%s: %s (GID %d) admitted secret ID %d; its set %v", phase, target.name, admitted.MgrGlobalID, secretID, ids)
		return true
	}
	var authorizerErr *cephx.AuthorizerError
	var rejection *ceph.AuthenticationError
	if refusal == nil {
		c.t.Fatalf("%s: %s admitted secret ID %d, which its set %v lacks: %+v", phase, target.name, secretID, ids, admitted)
	} else if !refusal.Refused || refusal.Stage != "authentication" || !errors.As(refusal.Err, &authorizerErr) || authorizerErr.Reason != cephx.RefusedUnknownSecret ||
		!errors.As(clientErr, &rejection) || rejection.Code != -13 {
		c.t.Fatalf("%s: %s did not refuse secret ID %d as unknown: %+v, client %v", phase, target.name, secretID, refusal, clientErr)
	}
	c.t.Logf("%s: %s refused secret ID %d at %s: %s; the client saw method %d code %d; its set %v", phase, target.name, secretID, refusal.Stage, refusal.Reason, rejection.Method, rejection.Code, ids)
	return false
}

// goGeneral presents an all-ones authorizer to target and requires the Go
// acceptor's refusal of the general secret ID before any key lookup.
func (c *refreshCell) goGeneral(phase string, target principalListener, authorizer *cephx.Authorizer) {
	c.t.Helper()
	var authorizerErr *cephx.AuthorizerError
	var rejection *ceph.AuthenticationError
	admitted, refusal, clientErr := principalPresent(c.t, c.ctx, c.admin, target, phase+" "+target.name, authorizer)
	if refusal == nil {
		c.t.Fatalf("%s: %s admitted the all-ones secret ID: %+v", phase, target.name, admitted)
	} else if !refusal.Refused || refusal.Stage != "authentication" || !errors.As(refusal.Err, &authorizerErr) || authorizerErr.Reason != cephx.RefusedGeneralSecret ||
		!errors.As(clientErr, &rejection) || rejection.Code != -13 {
		c.t.Fatalf("%s: %s did not refuse the all-ones secret ID as such: %+v, client %v", phase, target.name, refusal, clientErr)
	}
	c.t.Logf("%s: %s refused the all-ones secret ID at %s: %s; the client saw method %d code %d", phase, target.name, refusal.Stage, refusal.Reason, rejection.Method, rejection.Code)
}

// stockAdmit presents authorizer to the stock active MGR, pinned to its
// native address, nonce and GID and bracketed by a second native dump, and
// requires its admission.
func (c *refreshCell) stockAdmit(phase string, secretID uint64, authorizer *cephx.Authorizer) {
	c.t.Helper()
	c.step++
	epoch, err := lifetimeStock(c.t, c.ctx, c.controlDir, c.admin, c.stock, fmt.Sprintf("refresh-%d", c.step), authorizer)
	if err != nil {
		c.t.Fatalf("%s: mgr.%s/%d (native epochs %d..%d) refused secret ID %d: %v", phase, c.stock.ActiveName, c.stock.ActiveGID, c.stock.Epoch, epoch, secretID, err)
	}
	c.t.Logf("%s: mgr.%s/%d (native epochs %d..%d) authenticated secret ID %d", phase, c.stock.ActiveName, c.stock.ActiveGID, c.stock.Epoch, epoch, secretID)
}

// stockGeneral presents an all-ones authorizer to the stock active MGR and
// requires its refusal, and the MGR's own log line that the general
// service secret was not found for that ticket.
func (c *refreshCell) stockGeneral(phase string, authorizer *cephx.Authorizer) {
	c.t.Helper()
	c.step++
	baseline := lastRefusalLine(stockAuthRefusals(c.t, c.ctx, c.controlDir, fmt.Sprintf("refresh-%d-auth-0", c.step), c.stock.ActiveName))
	epoch, err := lifetimeStock(c.t, c.ctx, c.controlDir, c.admin, c.stock, fmt.Sprintf("refresh-%d", c.step), authorizer)
	var rejection *ceph.AuthenticationError
	if err == nil {
		c.t.Fatalf("%s: mgr.%s authenticated the all-ones secret ID", phase, c.stock.ActiveName)
	} else if !errors.As(err, &rejection) {
		c.t.Fatalf("%s: mgr.%s ended the all-ones handshake without an authentication refusal: %v", phase, c.stock.ActiveName, err)
	}
	for attempt, deadline := 1, time.Now().Add(20*time.Second); ; attempt++ {
		refusals := stockAuthRefusals(c.t, c.ctx, c.controlDir, fmt.Sprintf("refresh-%d-auth-%d", c.step, attempt), c.stock.ActiveName)
		if r, ok := stockRefusalAfter(refusals, baseline, "general_secret_missing", generalSecretID); ok {
			c.t.Logf("%s: mgr.%s/%d (native epochs %d..%d) refused the all-ones secret ID: method %d code %d; its log, line %d at %s: no general service secret for service %s secret_id %s",
				phase, c.stock.ActiveName, c.stock.ActiveGID, c.stock.Epoch, epoch, rejection.Method, rejection.Code, r.Line, r.Time, r.Service, r.SecretID)
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("%s: mgr.%s refused the all-ones secret ID but logged no missing general secret after line %d: %+v", phase, c.stock.ActiveName, baseline, refusals)
		}
		time.Sleep(time.Second)
	}
}

// pool builds n authorizers of ticket within its validity; each is used for
// one presentation, also after the ticket's expiry (see
// TestCephMgrTicketLifetimeIntegration).
func refreshPool(t *testing.T, ticket principalTicket, n int) []*cephx.Authorizer {
	t.Helper()
	var out []*cephx.Authorizer
	for range n {
		out = append(out, ticket.authorizer(t))
	}
	if !time.Now().Before(ticket.ticket.Expires) {
		t.Fatal("inconclusive, the ticket expired while its authorizers were built")
	}
	return out
}

// errWindowMissed ends a cohort whose acceptor sets moved past a required
// state before the test observed it. It is not a verdict; the next cohort
// starts with a fresh ticket.
var errWindowMissed = errors.New("window missed")

// TestCephMgrTicketRefreshSplitIntegration answers the remaining questions
// of #139: what two independently authenticated MGRs decide about one MGR
// service ticket while their rotating sets differ during a refresh, whether
// they keep validating one secret ID across a rollover, and what the
// all-ones (general) secret ID does at the stock and Go MGR acceptors.
//
// Source prediction (pinned): the MON seals every MGR service ticket with a
// rotating secret ID (KeyServer::build_session_auth_info and
// KeyServerData::get_service_secret: the second-oldest key, or the newest
// once that one expired); only a MON authorizing another MON uses the
// all-ones ID (Monitor::get_authorizer, the MON service only). An acceptor
// looks up the ticket's ID in its own rotating set (RotatingKeyRing::
// get_service_secret) and does not check the ticket's expiry
// (cephx_verify_authorizer), so its verdict is the residence of the ID in
// its own set. A stock daemon refreshes that set once its middle key expired
// min(30 s, auth_service_ticket_ttl/4) ago (MonClient::_check_auth_rotating),
// so two acceptors' sets differ by their refresh times, and by more when
// their TTL settings differ. For the all-ones ID, cephx_verify_authorizer
// looks up the service's entity name with an empty ID (EntityName::set_type
// on a fresh name) in the MGR's keyring (RotatingKeyRing::get_secret, then
// KeyRing::get_secret by exact name), which holds only mgr.<id>: the stock
// MGR refuses it whatever key sealed the ticket. The Go acceptor refuses it
// before any lookup (internal/cephx ServiceVerifier).
//
// Setup: two scoped mgr.<id> principals with distinct keys (compared in
// memory) authenticate as Go MGR daemons that never beacon, each with its
// own GID, rotating set and listener. "fresh" passes the MONs' running
// auth_service_ticket_ttl as ServiceTicketTTL, as a stock MGR reads it;
// "lagging" passes one hour, a setting Options documents as
// delaying each refresh up to 30 s after the held middle key expired. The
// stock active MGR is the third acceptor, pinned to the native MgrMap
// address, nonce and GID and bracketed by a second native dump.
//
// A cohort retains the admin's CLIENT MGR ticket X once its secret ID x is
// the lagging set's middle ID and held by both, and builds every authorizer
// of it within its validity. Phases, each required in the observed state of
// both sets around every Go presentation:
//
//   - agree: both sets hold x; fresh, lagging and the stock MGR admit X.
//     All-ones cell here: a ticket the test sealed with the rotating secret
//     of x (from the fresh set; the MON hands every mgr.* principal the same
//     set) is admitted by fresh, lagging and stock, the positive control of
//     the sealing; the same ticket info presented under the all-ones ID, and
//     one sealed with the target's own principal key under the all-ones ID
//     (stock: mgr.<active>, read with `auth get`; Go: its scoped key), is
//     refused by both acceptor kinds, the stock MGR logging that it has no
//     general service secret for that ticket;
//   - rolled: the fresh set has rolled over (its IDs changed; a set
//     fetched again with the same IDs does not count) and still holds x,
//     and the two sets differ; fresh, lagging and stock admit X, so one
//     secret ID is validated across the rollover by acceptors whose sets
//     differ;
//   - split, old ID: fresh dropped x, lagging still holds it; fresh refuses
//     X as an unknown secret ID and lagging admits it;
//   - split, new ID: the admin renewed to ticket Y, whose secret ID y fresh
//     holds and lagging does not yet; fresh and stock admit Y and lagging
//     refuses it as unknown;
//   - converged: lagging refreshed (its IDs changed); it admits Y, and
//     decides X by its new set.
//
// When a set moves past a required state before the test observed it, the
// cohort ends as a missed window (no verdict) and the next one starts, at
// most three times.
//
// Not covered: arm64, hosted native CI, tickets of other services, and the
// stock MGR's own rotating set (inferred from its handshake outcomes and its
// refusal log).
//
// Pinned sources: ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxProtocol.cc
// (cephx_verify_authorizer), ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxKeyServer.cc
// (get_service_secret, _rotate_secret, build_session_auth_info),
// ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc (get_authorizer),
// ceph/ceph/blob/v20.2.4/src/auth/RotatingKeyRing.cc,
// ceph/ceph/blob/v20.2.4/src/auth/KeyRing.h,
// ceph/ceph/blob/v20.2.4/src/common/entity_name.cc (set_type),
// ceph/ceph/blob/v20.2.4/src/mon/MonClient.cc (_check_auth_rotating).
//
//spec:live MGR acceptor
//scenario:row mgr-daemon.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mgrticketrefreshsplit key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mgr-daemon-control
//scenario:row mgr-daemon.aes.ip4.crc.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mgrticketrefreshsplit key=aes service=aes mode=crc family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mgr-daemon-control
//scenario:row mgr-daemon.aes256k.ip6.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mgrticketrefreshsplit key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mgr-daemon-control
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated needs the stock active MGR unchanged for several service ticket lifetimes; creates and removes two scoped MGR principals
func TestCephMgrTicketRefreshSplitIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" || os.Getenv("CEPH_MSGR_TEST_MGR_COUNT") != "2" || os.Getenv("CEPH_MSGR_TEST_OSD") != "1" {
		t.Skip("requires the disposable one-OSD two-MGR fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	if _, admitted := wipeDump(t, ctx, controlDir, "refresh-admission"); !admitted {
		t.Skip("reading the native MgrMap requires this test alone with fixture capability mgr-daemon-control")
	}
	base := controltest.NativeOptions(t)
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	ttl := principalRunningTTL(t, ctx, admin)
	suffix := time.Now().UnixNano() % 1_000_000
	fresh, freshKey, stopFresh := startPrincipalListener(t, ctx, admin, base, ttl, fmt.Sprintf("gorf%d", suffix))
	defer stopFresh()
	lagging, laggingKey, stopLagging := startPrincipalListener(t, ctx, admin, base, time.Hour, fmt.Sprintf("gorl%d", suffix))
	defer stopLagging()
	probe := make([]byte, 32)
	if _, err := rand.Read(probe); err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(cephx.FromKey(freshKey).Signature(probe), cephx.FromKey(laggingKey).Signature(probe)) || fresh.daemon.Identity().GlobalID == lagging.daemon.Identity().GlobalID {
		t.Fatal("the two scoped MGR principals share a key or a GID")
	}
	c := &refreshCell{t: t, ctx: ctx, controlDir: controlDir, admin: admin, base: base, fresh: fresh, lagging: lagging}
	c.stock = wipeDumpUntil(t, ctx, controlDir, "refresh-stock", func(d wipeMgrDump) bool { return d.Available && d.ActiveGID != 0 && len(d.ActiveAddrs.Addrvec) > 0 })
	t.Logf("fresh %s (GID %d, ServiceTicketTTL %v) and lagging %s (GID %d, ServiceTicketTTL %v) with distinct keys; stock mgr.%s/%d active at native epoch %d; MONs run service ticket TTL %v",
		fresh.name, fresh.daemon.Identity().GlobalID, ttl, lagging.name, lagging.daemon.Identity().GlobalID, time.Hour, c.stock.ActiveName, c.stock.ActiveGID, c.stock.Epoch, ttl)

	general := false
	for cohort := 1; ; cohort++ {
		err := c.cohort(cohort, !general, freshKey)
		if err == nil {
			break
		}
		general = true
		if !errors.Is(err, errWindowMissed) || cohort == 3 {
			t.Fatalf("cohort %d: %v", cohort, err)
		}
		t.Logf("cohort %d: %v; starting the next cohort", cohort, err)
	}
	after, _ := wipeDump(t, ctx, controlDir, "refresh-end")
	if after.ActiveGID != c.stock.ActiveGID {
		t.Fatalf("inconclusive, the stock active MGR changed during the run: %+v -> %+v", c.stock, after)
	}
}

// cohort runs the phases with one retained ticket. withGeneral adds the
// all-ones cell to the agree phase (once per run).
func (c *refreshCell) cohort(cohort int, withGeneral bool, freshKey ceph.Key) error {
	t := c.t
	label := fmt.Sprintf("cohort %d", cohort)
	fresh, lagging := c.fresh, c.lagging
	// The lagging set's middle ID, held by both and sealing the admin's
	// ticket, gives the widest windows: fresh rolls over 3 s after that key
	// expires and drops it 15 s after, lagging refreshes 30 s after.
	var retained principalTicket
	for deadline := time.Now().Add(4 * time.Minute); ; {
		keys := lagging.daemon.State().RotatingKeys
		auth := client.Of(c.admin).SnapshotAuth()
		ticket, ok := auth.Tickets[ceph.EntityTypeMgr]
		if len(keys.Keys) == 3 && ok && ticket.SecretID == keys.Keys[1].ID && time.Until(ticket.Expires) >= 2*time.Second {
			if held, _ := lifetimeHolds(fresh.daemon, ticket.SecretID); held {
				retained = principalTicket{auth: auth, ticket: ticket}
				break
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("no admin MGR ticket sealed with the lagging set's middle ID within 4 minutes: lagging %v", wipeIDs(keys))
		}
		select {
		case <-c.ctx.Done():
			return c.ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	x := retained.ticket.SecretID
	pool := refreshPool(t, retained, 10)
	take := func() *cephx.Authorizer { a := pool[0]; pool = pool[1:]; return a }
	// Rollover and refresh are changes of the held IDs: Generation counts
	// every complete set published, also an identical one fetched again
	// (for example after a MON session reconnect).
	freshIDs := wipeIDs(fresh.daemon.State().RotatingKeys)
	t.Logf("%s: retained ticket X, secret ID %d, %v of validity; fresh %v, lagging %v",
		label, x, time.Until(retained.ticket.Expires).Round(time.Millisecond), freshIDs, wipeIDs(lagging.daemon.State().RotatingKeys))

	// Agree.
	phase := label + " agree"
	if !c.goVerdict(phase, fresh, x, take()) || !c.goVerdict(phase, lagging, x, take()) {
		return fmt.Errorf("%s: inconclusive, a set lost secret ID %d before the agree phase", phase, x)
	}
	c.stockAdmit(phase, x, take())
	if withGeneral {
		c.generalCell(label+" all-ones", retained, x, freshKey)
	}

	// Rolled: fresh rolled over and still holds x; lagging still holds it.
	phase = label + " rolled"
	if err := c.await(phase, retained.ticket.Expires.Add(2*time.Minute), func(f, l presence.RotatingKeys) (bool, error) {
		return refreshRolled(freshIDs, x, f, l)
	}); err != nil {
		return err
	}
	if !c.goVerdict(phase, fresh, x, take()) || !c.goVerdict(phase, lagging, x, take()) {
		return fmt.Errorf("%w: a set dropped secret ID %d during the rolled phase", errWindowMissed, x)
	}
	c.stockAdmit(phase, x, take())
	if ok, err := refreshRolled(freshIDs, x, fresh.daemon.State().RotatingKeys, lagging.daemon.State().RotatingKeys); !ok || err != nil {
		t.Fatalf("%s: inconclusive, the sets left the rolled state during the phase: fresh %v, lagging %v", phase, wipeIDs(fresh.daemon.State().RotatingKeys), wipeIDs(lagging.daemon.State().RotatingKeys))
	}
	t.Logf("%s: secret ID %d validated by fresh after its rollover (%v), by lagging (%v) and by the stock MGR; X's expiry %v from now",
		phase, x, wipeIDs(fresh.daemon.State().RotatingKeys), wipeIDs(lagging.daemon.State().RotatingKeys), time.Until(retained.ticket.Expires).Round(time.Millisecond))

	// Split, old ID: fresh dropped x, lagging still holds it.
	phase = label + " split old"
	if err := c.await(phase, retained.ticket.Expires.Add(2*time.Minute), func(f, l presence.RotatingKeys) (bool, error) {
		switch {
		case !slices.Contains(wipeIDs(l), x):
			return false, fmt.Errorf("%w: lagging dropped secret ID %d before fresh did: fresh %v, lagging %v", errWindowMissed, x, wipeIDs(f), wipeIDs(l))
		case !slices.Contains(wipeIDs(f), x):
			return true, nil
		}
		return false, nil
	}); err != nil {
		return err
	}
	splitIDs := wipeIDs(lagging.daemon.State().RotatingKeys)
	if c.goVerdict(phase, fresh, x, take()) || !c.goVerdict(phase, lagging, x, take()) {
		t.Fatalf("%s: inconclusive, the sets moved during the phase", phase)
	}
	t.Logf("%s: one ticket, two verdicts: fresh %v refused secret ID %d, lagging %v admitted it",
		phase, wipeIDs(fresh.daemon.State().RotatingKeys), x, wipeIDs(lagging.daemon.State().RotatingKeys))

	// Split, new ID: an admin ticket fresh holds and lagging does not.
	phase = label + " split new"
	var renewed principalTicket
	for deadline := time.Now().Add(2 * time.Minute); ; {
		l := lagging.daemon.State().RotatingKeys
		if refreshChanged(splitIDs, l) {
			return fmt.Errorf("%w: lagging refreshed before the admin held a ticket it lacks: lagging %v", errWindowMissed, wipeIDs(l))
		}
		auth := client.Of(c.admin).SnapshotAuth()
		if ticket, ok := auth.Tickets[ceph.EntityTypeMgr]; ok && time.Until(ticket.Expires) >= 2*time.Second && !slices.Contains(wipeIDs(l), ticket.SecretID) {
			if held, _ := lifetimeHolds(fresh.daemon, ticket.SecretID); held {
				renewed = principalTicket{auth: auth, ticket: ticket}
				break
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("no admin MGR ticket only fresh holds within 2 minutes")
		}
		select {
		case <-c.ctx.Done():
			return c.ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	y := renewed.ticket.SecretID
	renewedPool := refreshPool(t, renewed, 5)
	takeRenewed := func() *cephx.Authorizer { a := renewedPool[0]; renewedPool = renewedPool[1:]; return a }
	if !c.goVerdict(phase, fresh, y, takeRenewed()) || c.goVerdict(phase, lagging, y, takeRenewed()) {
		t.Fatalf("%s: inconclusive, the sets moved during the phase", phase)
	}
	c.stockAdmit(phase, y, takeRenewed())
	if l := lagging.daemon.State().RotatingKeys; refreshChanged(splitIDs, l) {
		t.Fatalf("%s: inconclusive, lagging refreshed during the split phases: %v", phase, wipeIDs(l))
	}
	t.Logf("%s: one ticket, two verdicts: fresh %v and the stock MGR admitted secret ID %d, lagging %v refused it",
		phase, wipeIDs(fresh.daemon.State().RotatingKeys), y, wipeIDs(lagging.daemon.State().RotatingKeys))

	// Converged: lagging refreshed.
	phase = label + " converged"
	if err := c.await(phase, time.Now().Add(2*time.Minute), func(f, l presence.RotatingKeys) (bool, error) {
		return refreshChanged(splitIDs, l), nil
	}); err != nil {
		return err
	}
	if !c.goVerdict(phase, lagging, y, takeRenewed()) {
		t.Fatalf("%s: lagging's refreshed set %v lacks secret ID %d", phase, wipeIDs(lagging.daemon.State().RotatingKeys), y)
	}
	c.goVerdict(phase, lagging, x, take())
	t.Logf("%s: after its refresh lagging %v decides as fresh %v did for its set: secret ID %d admitted, secret ID %d by membership",
		phase, wipeIDs(lagging.daemon.State().RotatingKeys), wipeIDs(fresh.daemon.State().RotatingKeys), y, x)
	return nil
}

// refreshRolled is the rolled checkpoint: fresh's IDs differ from initial
// (a rollover, not a republication of the same set), both sets still hold
// x, and the two sets differ. A set that dropped x first ends the cohort
// as a missed window.
func refreshRolled(initial []uint64, x uint64, fresh, lagging presence.RotatingKeys) (bool, error) {
	f, l := wipeIDs(fresh), wipeIDs(lagging)
	if !slices.Contains(f, x) || !slices.Contains(l, x) {
		return false, fmt.Errorf("%w: a set dropped secret ID %d before fresh rolled over while holding it: fresh %v, lagging %v", errWindowMissed, x, f, l)
	}
	return refreshChanged(initial, fresh) && !slices.Equal(f, l), nil
}

// refreshChanged reports whether the set's IDs differ from before.
func refreshChanged(before []uint64, now presence.RotatingKeys) bool {
	return !slices.Equal(before, wipeIDs(now))
}

// await polls both sets until done reports true, an error, or the deadline.
func (c *refreshCell) await(phase string, deadline time.Time, done func(fresh, lagging presence.RotatingKeys) (bool, error)) error {
	for {
		f, l := c.fresh.daemon.State().RotatingKeys, c.lagging.daemon.State().RotatingKeys
		ok, err := done(f, l)
		if err != nil || ok {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s: the sets did not reach the phase by %s: fresh %v, lagging %v", phase, deadline.UTC().Format(time.RFC3339), wipeIDs(f), wipeIDs(l))
		}
		select {
		case <-c.ctx.Done():
			return c.ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// generalCell presents tickets the test sealed itself (forgedTicket): under
// the rotating secret ID x as the sealing's positive control, then under
// the all-ones ID, sealed with the rotating secret of x and with the
// target's own principal key.
func (c *refreshCell) generalCell(phase string, retained principalTicket, x uint64, freshKey ceph.Key) {
	t := c.t
	rotating, ok := c.fresh.daemon.core.RotatingKey(x)
	if !ok {
		t.Fatalf("%s: inconclusive, fresh no longer holds secret ID %d", phase, x)
	}
	validity := time.Minute
	sealedControl := forgedTicket(t, retained, c.base.Identity, rotating, x, validity)
	if !c.goVerdict(phase+" sealed-control", c.fresh, x, sealedControl.authorizer(t)) || !c.goVerdict(phase+" sealed-control", c.lagging, x, sealedControl.authorizer(t)) {
		t.Fatalf("%s: inconclusive, a set lost secret ID %d", phase, x)
	}
	c.stockAdmit(phase+" sealed-control", x, sealedControl.authorizer(t))

	rotatingGeneral := forgedTicket(t, retained, c.base.Identity, rotating, generalSecretID, validity)
	c.goGeneral(phase+" rotating-key", c.fresh, rotatingGeneral.authorizer(t))
	c.goGeneral(phase+" rotating-key", c.lagging, rotatingGeneral.authorizer(t))
	c.stockGeneral(phase+" rotating-key", rotatingGeneral.authorizer(t))

	c.goGeneral(phase+" own-principal-key", c.fresh, forgedTicket(t, retained, c.base.Identity, cephx.FromKey(freshKey), generalSecretID, validity).authorizer(t))
	var entries []struct {
		Entity string `json:"entity"`
		Key    string `json:"key"`
	}
	entity := "mgr." + c.stock.ActiveName
	if err := json.Unmarshal(wipeCommand(t, c.ctx, c.admin, map[string]any{"prefix": "auth get", "entity": entity, "format": "json"}), &entries); err != nil || len(entries) != 1 || entries[0].Entity != entity {
		t.Fatal("native stock MGR principal", entity, err)
	}
	stockKey, err := ceph.ParseKey(entries[0].Key)
	if err != nil {
		t.Fatal("stock MGR principal key", entity, err)
	}
	c.stockGeneral(phase+" own-principal-key", forgedTicket(t, retained, c.base.Identity, cephx.FromKey(stockKey), generalSecretID, validity).authorizer(t))
	t.Logf("%s: a ticket sealed by the test with the rotating secret of %d is admitted under that ID by both Go acceptors and the stock MGR; under the all-ones ID it is refused by all three, and so is one sealed with the target's own principal key", phase, x)
}

// TestRefreshCheckpointsNeedChangedIDs: a republished identical set (a
// higher Generation with the same IDs) is neither a rollover nor a
// refresh; a changed set is, while both sets hold x and differ; equal sets
// are not the rolled state, and a dropped x is a missed window.
func TestRefreshCheckpointsNeedChangedIDs(t *testing.T) {
	set := func(generation uint64, ids ...uint64) presence.RotatingKeys {
		k := presence.RotatingKeys{Generation: generation}
		for _, id := range ids {
			k.Keys = append(k.Keys, presence.RotatingKey{ID: id})
		}
		return k
	}
	initial := []uint64{3, 4, 5}
	if ok, err := refreshRolled(initial, 4, set(2, 3, 4, 5), set(1, 3, 4, 5)); ok || err != nil {
		t.Error("an identical republished set was taken as a rollover", ok, err)
	}
	if ok, err := refreshRolled(initial, 4, set(2, 4, 5, 6), set(1, 3, 4, 5)); !ok || err != nil {
		t.Error("a rolled set holding x was not taken", ok, err)
	}
	if ok, err := refreshRolled(initial, 4, set(2, 4, 5, 6), set(2, 4, 5, 6)); ok || err != nil {
		t.Error("equal sets were taken as the rolled state", ok, err)
	}
	if _, err := refreshRolled(initial, 4, set(3, 5, 6, 7), set(1, 3, 4, 5)); !errors.Is(err, errWindowMissed) {
		t.Error("a dropped x was not a missed window", err)
	}
	if refreshChanged(initial, set(9, 3, 4, 5)) || !refreshChanged(initial, set(2, 5, 6, 7)) {
		t.Error("refresh detection follows Generation instead of the IDs")
	}
}
