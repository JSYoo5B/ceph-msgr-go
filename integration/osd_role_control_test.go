package integration_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mgrservice"
	osdclient "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// osdRoleAdmitted asks the fixture whether this run admits the
// osd-role-control capability.
func osdRoleAdmitted(t *testing.T, ctx context.Context, controlDir string) bool {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "osd-role-admission", "osd-role-admission-completed", "osd-role"); err != nil {
		t.Fatal("OSD role admission:", err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "osd-role-admission.json"))
	var answer struct {
		Label    string `json:"label"`
		Admitted bool   `json:"admitted"`
	}
	if err != nil || json.Unmarshal(data, &answer) != nil || answer.Label != "osd-role" {
		t.Fatal("OSD role admission receipt:", err, string(data))
	}
	return answer.Admitted
}

// osdRoleMONLogCounts is the fixture's osd-role-mon-log receipt: counts of the
// MON log lines
// for the subject OSD and the stock osd.0. Counts only grow.
type osdRoleMONLogCounts struct {
	Label          string `json:"label"`
	Admitted       bool   `json:"admitted"`
	Caps           int    `json:"caps"`
	FSID           int    `json:"fsid"`
	Reef           int    `json:"reef"`
	Squid          int    `json:"squid"`
	UUID           int    `json:"uuid"`
	Reported       int    `json:"reported"`
	Canceled       int    `json:"canceled"`
	ReportedByPeer int    `json:"reported_by_peer"`
	Failed         int    `json:"failed"`
	MarkedDead     int    `json:"marked_dead"`
}

// osdRoleMONLog asks the fixture for the MON log counts of osd.<id>, the
// FSID refusals counted for sentFSID.
func osdRoleMONLog(t *testing.T, ctx context.Context, controlDir string, id int, sentFSID string) osdRoleMONLogCounts {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "osd-role-mon-log", "osd-role-mon-log-completed", "osd-role", strconv.Itoa(id), sentFSID, "0"); err != nil {
		t.Fatal("OSD role MON log:", err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "osd-role-mon-log.json"))
	var counts osdRoleMONLogCounts
	if err != nil || json.Unmarshal(data, &counts) != nil || counts.Label != "osd-role" || !counts.Admitted {
		t.Fatal("OSD role MON log receipt:", err, string(data))
	}
	return counts
}

// osdRoleMONLogUntil polls the MON log counts every two seconds until ok
// holds or the bound passes, calling again (if set) every ten seconds.
func osdRoleMONLogUntil(t *testing.T, ctx context.Context, controlDir string, id int, sentFSID string, bound time.Duration, what string, ok func(osdRoleMONLogCounts) bool, again func()) osdRoleMONLogCounts {
	t.Helper()
	deadline, next := time.Now().Add(bound), time.Now().Add(10*time.Second)
	for {
		counts := osdRoleMONLog(t, ctx, controlDir, id, sentFSID)
		if ok(counts) {
			return counts
		}
		if !pollAgainOrFail(t, ctx, deadline, 2*time.Second, what) {
			t.Fatalf("%s: not in the MON logs within %v (%+v)", what, bound, counts)
		}
		if again != nil && time.Now().After(next) {
			again()
			next = time.Now().Add(10 * time.Second)
		}
	}
}

// osdRoleOSDLogCounts is the fixture's osd-role-osd-log receipt.
type osdRoleOSDLogCounts struct {
	Label    string `json:"label"`
	Admitted bool   `json:"admitted"`
	BadFSID  int    `json:"bad_fsid"`
}

// osdRoleOSDLog asks the fixture how often the stock osd.0 logged dropping a
// ping from osd.<id> that carried sentFSID.
func osdRoleOSDLog(t *testing.T, ctx context.Context, controlDir string, id int, sentFSID string) osdRoleOSDLogCounts {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "osd-role-osd-log", "osd-role-osd-log-completed", "osd-role", "0", strconv.Itoa(id), sentFSID); err != nil {
		t.Fatal("OSD role OSD log:", err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "osd-role-osd-log.json"))
	var counts osdRoleOSDLogCounts
	if err != nil || json.Unmarshal(data, &counts) != nil || counts.Label != "osd-role" || !counts.Admitted {
		t.Fatal("OSD role OSD log receipt:", err, string(data))
	}
	return counts
}

// osdRoleConfigEntry is one entry of `config dump --format json`.
type osdRoleConfigEntry struct {
	Section string `json:"section"`
	Name    string `json:"name"`
}

// osdRoleConfig sets name for who in the central configuration database,
// which must not hold it yet, and returns its removal (idempotent).
func osdRoleConfig(t *testing.T, ctx context.Context, admin *control.Client, who, name, value string) func() {
	t.Helper()
	var dump []osdRoleConfigEntry
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "config dump", "format": "json"}), &dump); err != nil {
		t.Fatal("config dump", err)
	}
	if slices.Contains(dump, osdRoleConfigEntry{Section: who, Name: name}) {
		t.Fatalf("%s %s is already in the configuration database", who, name)
	}
	adminCommand(t, ctx, admin, map[string]any{"prefix": "config set", "who": who, "name": name, "value": value})
	removed := false
	return func() {
		if removed {
			return
		}
		removed = true
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		adminCommand(t, cleanup, admin, map[string]any{"prefix": "config rm", "who": who, "name": name})
	}
}

// mgrAdminCommand sends a MGR command and fails on any error.
func mgrAdminCommand(t *testing.T, ctx context.Context, admin *control.Client, command map[string]any) []byte {
	t.Helper()
	encoded, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	result, err := admin.MgrCommand(ctx, ceph.Command{JSON: encoded})
	if err != nil || result.Code != 0 {
		t.Fatalf("native MGR command %v: code %d %q %v", command["prefix"], result.Code, result.Message, err)
	}
	return result.Data
}

// nativeOSDRoleEntry is one OSD of the native `osd dump --format json`.
type nativeOSDRoleEntry struct {
	OSD     int                                  `json:"osd"`
	UUID    string                               `json:"uuid"`
	Up      int                                  `json:"up"`
	In      int                                  `json:"in"`
	UpFrom  uint32                               `json:"up_from"`
	UpThru  uint32                               `json:"up_thru"`
	DownAt  uint32                               `json:"down_at"`
	Public  struct{ Addrvec []nativeMgrAddress } `json:"public_addrs"`
	Cluster struct{ Addrvec []nativeMgrAddress } `json:"cluster_addrs"`
	HBBack  struct{ Addrvec []nativeMgrAddress } `json:"heartbeat_back_addrs"`
	HBFront struct{ Addrvec []nativeMgrAddress } `json:"heartbeat_front_addrs"`
	State   []string                             `json:"state"`
}

// nativeOSDXInfo is one osd_xinfo entry (OSDMap.cc osd_xinfo_t::dump).
type nativeOSDXInfo struct {
	OSD                  int    `json:"osd"`
	Features             uint64 `json:"features"`
	LastPurgedSnapsScrub string `json:"last_purged_snaps_scrub"`
	DeadEpoch            uint32 `json:"dead_epoch"`
}

type nativeOSDRoleDump struct {
	Epoch  uint32               `json:"epoch"`
	FSID   string               `json:"fsid"`
	MaxOSD int                  `json:"max_osd"`
	OSDs   []nativeOSDRoleEntry `json:"osds"`
	XInfo  []nativeOSDXInfo     `json:"osd_xinfo"`
}

func osdRoleDump(t *testing.T, ctx context.Context, admin *control.Client) nativeOSDRoleDump {
	t.Helper()
	var dump nativeOSDRoleDump
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd dump", "format": "json"}), &dump); err != nil {
		t.Fatal("native osd dump", err)
	}
	return dump
}

func (d nativeOSDRoleDump) osd(id int) (nativeOSDRoleEntry, bool) {
	i := slices.IndexFunc(d.OSDs, func(e nativeOSDRoleEntry) bool { return e.OSD == id })
	if i < 0 {
		return nativeOSDRoleEntry{}, false
	}
	return d.OSDs[i], true
}

func (d nativeOSDRoleDump) xinfo(id int) (nativeOSDXInfo, bool) {
	i := slices.IndexFunc(d.XInfo, func(x nativeOSDXInfo) bool { return x.OSD == id })
	if i < 0 {
		return nativeOSDXInfo{}, false
	}
	return d.XInfo[i], true
}

// utimeSeconds parses a utime_t as osd_xinfo_t::dump streams it (local time,
// ceph/ceph/blob/v20.2.4/src/common/utime.h localtime); -1 if it does not
// parse.
func utimeSeconds(text string) int64 {
	at, err := time.Parse("2006-01-02T15:04:05.000000-0700", text)
	if err != nil {
		return -1
	}
	return at.Unix()
}

// osdRoleUntil polls the native OSD map once per second until ok holds or
// the bound passes.
func osdRoleUntil(t *testing.T, ctx context.Context, admin *control.Client, bound time.Duration, what string, ok func(nativeOSDRoleDump) bool) nativeOSDRoleDump {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		dump := osdRoleDump(t, ctx, admin)
		if ok(dump) {
			return dump
		}
		if !pollAgainOrFail(t, ctx, deadline, time.Second, what) {
			t.Fatalf("%s: not seen within %v (native map epoch %d)", what, bound, dump.Epoch)
		}
	}
}

func nativeOSDAddresses(t *testing.T, native []nativeMgrAddress) []ceph.Address {
	t.Helper()
	var out []ceph.Address
	for _, a := range native {
		endpoint, err := netip.ParseAddrPort(a.Addr)
		kind := map[string]uint32{"v1": 1, "v2": 2}[a.Type]
		if err != nil || kind == 0 {
			t.Fatal("native address", a, err)
		}
		out = append(out, ceph.Address{Type: kind, Nonce: a.Nonce, Endpoint: endpoint})
	}
	return out
}

func nativeV2Address(t *testing.T, native []nativeMgrAddress) ceph.Address {
	t.Helper()
	addresses := nativeOSDAddresses(t, native)
	i := slices.IndexFunc(addresses, func(a ceph.Address) bool { return a.Type == 2 })
	if i < 0 {
		t.Fatal("no v2 address in", native)
	}
	return addresses[i]
}

func sameOSDAddresses(native []nativeMgrAddress, addresses []ceph.Address) bool {
	if len(native) != len(addresses) {
		return false
	}
	for i, a := range addresses {
		kind := map[uint32]string{1: "v1", 2: "v2"}[a.Type]
		if native[i].Type != kind || native[i].Addr != a.Endpoint.String() || native[i].Nonce != a.Nonce {
			return false
		}
	}
	return true
}

// encodeTestSuperblock is the consumer's OSDSuperblock 11/5
// (ceph/ceph/blob/v20.2.4/src/osd/osd_types.cc OSDSuperblock::encode) for a
// fresh OSD: empty compat sets and map ranges.
func encodeTestSuperblock(fsid, osdFSID [16]byte, whoami int32, epoch uint32) []byte {
	e := wire.Encoder{}
	e.Raw(fsid[:])
	e.U32(uint32(whoami))
	e.U32(epoch)
	e.U32(0) // oldest_map
	e.U32(0) // newest_map
	e.U64(0) // weight, a double
	for range 3 {
		e.U64(1) // FeatureSet mask
		e.U32(0) // no names
	}
	e.U32(0) // clean_thru
	e.U32(0) // mounted
	e.Raw(osdFSID[:])
	e.U32(0) // last_epoch_marked_full
	e.U32(0) // pool_last_epoch_marked_full
	e.U32(0) // purged_snaps_last
	e.U32(0)
	e.U32(0) // last_purged_snaps_scrub
	e.U32(0) // cluster_osdmap_trim_lower_bound
	e.U32(0) // mapc
	out := wire.Encoder{}
	out.Struct(11, 5, e.Data)
	return out.Data
}

// encodeTestOSDStat is the consumer's osd_stat_t 14/2
// (ceph/ceph/blob/v20.2.4/src/osd/osd_types.cc osd_stat_t::encode) of an
// OSD without PGs: the store_statfs_t 1/1 total, available and allocated
// bytes with the compatibility kB fields derived from them as the stock
// encoder derives them, hb_peers, objectstore_perf_stat_t (2/2 in
// nanoseconds for a session with OS_PERF_STAT_NS, else 1/1 in whole
// milliseconds), one OSD and no alerts or ping times.
func encodeTestOSDStat(upFrom uint32, seq uint64, peers []int32, total, available, allocated, commitNS, applyNS uint64, perfNS bool) []byte {
	e := wire.Encoder{}
	e.U64(total >> 10)               // kb
	e.U64((total - available) >> 10) // kb_used, raw
	e.U64(available >> 10)           // kb_avail
	e.U32(0)                         // snap_trim_queue_len
	e.U32(0)                         // num_snap_trimming
	e.U32(uint32(len(peers)))
	for _, p := range peers {
		e.U32(uint32(p))
	}
	e.U32(0) // num_hb_out
	histogram := wire.Encoder{}
	histogram.U32(0)
	e.Struct(1, 1, histogram.Data) // op_queue_age_hist
	perf := wire.Encoder{}
	if perfNS {
		perf.U64(commitNS)
		perf.U64(applyNS)
		e.Struct(2, 2, perf.Data)
	} else {
		perf.U32(uint32(commitNS / 1_000_000))
		perf.U32(uint32(applyNS / 1_000_000))
		e.Struct(1, 1, perf.Data)
	}
	e.U32(upFrom)
	e.U64(seq)
	e.U32(0)               // num_pgs
	e.U64(allocated >> 10) // kb_used_data
	e.U64(0)               // kb_used_omap
	e.U64(0)               // kb_used_meta
	statfs := wire.Encoder{}
	for _, v := range []uint64{total, available, 0, allocated, allocated, 0, 0, 0, 0, 0} {
		statfs.U64(v)
	}
	e.Struct(1, 1, statfs.Data)
	e.U32(0) // os_alerts
	e.U64(0) // num_shards_repaired
	e.U32(1) // num_osds
	e.U32(1) // num_per_pool_osds
	e.U32(1) // num_per_pool_omap_osds
	e.U32(0) // hb_pingtime
	out := wire.Encoder{}
	out.Struct(14, 2, e.Data)
	return out.Data
}

// nativeOSDStat is one osd_stat of `pg dump osds` (PGMap.cc
// dump_osd_stats, osd_types.cc osd_stat_t::dump).
type nativeOSDStat struct {
	OSD     int    `json:"osd"`
	PoolID  *int64 `json:"poolid"`
	UpFrom  uint32 `json:"up_from"`
	Seq     uint64 `json:"seq"`
	KB      uint64 `json:"kb"`
	KBAvail uint64 `json:"kb_avail"`
	Statfs  struct {
		Total     uint64 `json:"total"`
		Available uint64 `json:"available"`
		Allocated uint64 `json:"allocated"`
	} `json:"statfs"`
	HBPeers  []int `json:"hb_peers"`
	PerfStat struct {
		CommitNS uint64 `json:"commit_latency_ns"`
		ApplyNS  uint64 `json:"apply_latency_ns"`
	} `json:"perf_stat"`
}

// nativeOSDStats reads the osd_stat entries of `pg dump osds`. The dump
// opens named sections without an enclosing object, so the output is read
// as a stream of values: arrays of entries (pool_statfs entries, which
// carry a poolid, are skipped) or an object holding osd_stats.
func nativeOSDStats(t *testing.T, data []byte) []nativeOSDStat {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(data))
	var out []nativeOSDStat
	for {
		var raw json.RawMessage
		err := decoder.Decode(&raw)
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("pg dump osds: %v (%q)", err, data)
		}
		var list []nativeOSDStat
		if raw = bytes.TrimSpace(raw); len(raw) > 0 && raw[0] == '{' {
			var wrapped struct {
				OSDStats []nativeOSDStat `json:"osd_stats"`
			}
			err = json.Unmarshal(raw, &wrapped)
			list = wrapped.OSDStats
		} else {
			err = json.Unmarshal(raw, &list)
		}
		if err != nil {
			t.Fatalf("pg dump osds: %v (%q)", err, data)
		}
		for _, s := range list {
			if s.PoolID == nil {
				out = append(out, s)
			}
		}
	}
}

// nativeOSDPerf is one osd_perf_infos entry of `osd perf` (PGMap.cc
// dump_osd_perf_stats).
type nativeOSDPerf struct {
	ID    int `json:"id"`
	Stats struct {
		CommitNS uint64 `json:"commit_latency_ns"`
		ApplyNS  uint64 `json:"apply_latency_ns"`
	} `json:"perf_stats"`
}

// nativeOSDPerfs reads `osd perf`, with or without its osdstats section.
func nativeOSDPerfs(t *testing.T, data []byte) []nativeOSDPerf {
	t.Helper()
	var perf struct {
		Wrapped *struct {
			Infos []nativeOSDPerf `json:"osd_perf_infos"`
		} `json:"osdstats"`
		Infos []nativeOSDPerf `json:"osd_perf_infos"`
	}
	if err := json.Unmarshal(data, &perf); err != nil {
		t.Fatalf("osd perf: %v (%q)", err, data)
	}
	if perf.Wrapped != nil {
		return perf.Wrapped.Infos
	}
	return perf.Infos
}

// nativePingTimes is the network_ping_times section of a stock OSD's
// dump_osd_network (ceph/ceph/blob/v20.2.4/src/osd/OSD.cc).
type nativePingTimes struct {
	Threshold int `json:"threshold"`
	Entries   []struct {
		LastUpdate string             `json:"last update"`
		Stale      bool               `json:"stale"`
		From       int                `json:"from osd"`
		To         int                `json:"to osd"`
		Interface  string             `json:"interface"`
		Average    map[string]float64 `json:"average"`
	} `json:"entries"`
}

// parseUUID parses the canonical text form of a UUID.
func parseUUID(t *testing.T, text string) [16]byte {
	t.Helper()
	var out [16]byte
	clean := ""
	for _, r := range text {
		if r != '-' {
			clean += string(r)
		}
	}
	raw, err := hex.DecodeString(clean)
	if err != nil || len(raw) != 16 {
		t.Fatal("UUID", text, err)
	}
	copy(out[:], raw)
	return out
}

// randomUUID returns a random version 4 UUID in its canonical text form.
func randomUUID(t *testing.T) string {
	t.Helper()
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatal(err)
	}
	raw[6], raw[8] = raw[6]&0x0f|0x40, raw[8]&0x3f|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", raw[0:4], raw[4:6], raw[6:8], raw[8:10], raw[10:16])
}

// emptyAuthorizer presents a CephX AUTH_REQUEST without an authorizer.
type emptyAuthorizer struct{}

func (emptyAuthorizer) Method() uint32           { return ceph.AuthMethodCephX }
func (emptyAuthorizer) Initial() ([]byte, error) { return nil, nil }
func (emptyAuthorizer) More([]byte) ([]byte, error) {
	return nil, errors.New("no authorizer to continue")
}
func (emptyAuthorizer) Done(uint64, []byte, bool) (messenger.SessionKey, []byte, error) {
	return nil, nil, errors.New("no authorizer to finish")
}

// heartbeatServer answers every PING on the accepted sessions of one
// channel with PING_REPLY, as a stock OSD does, unless withhold is set, and
// records what it saw.
type heartbeatServer struct {
	mu       sync.Mutex
	channel  osd.HeartbeatChannel
	sessions []osd.HeartbeatIdentity
	pings    int
	withheld int
	withhold bool
	ended    []error
	changed  chan struct{}
	epoch    func() uint32
	fsid     [16]byte
	upFrom   func() uint32
	start    time.Time
}

func (h *heartbeatServer) signal() { close(h.changed); h.changed = make(chan struct{}) } // mu held

func (h *heartbeatServer) serve(ctx context.Context, l *osd.HeartbeatListener) {
	for {
		s, err := l.Accept(ctx)
		if err != nil {
			return
		}
		h.mu.Lock()
		h.sessions = append(h.sessions, s.Identity())
		h.signal()
		h.mu.Unlock()
		go func() {
			for {
				m, err := s.Next(ctx)
				if err != nil {
					h.mu.Lock()
					h.ended = append(h.ended, err)
					h.signal()
					h.mu.Unlock()
					return
				}
				if m.Ping == nil || m.Ping.Op != cephosd.OSDPingPing {
					continue
				}
				h.mu.Lock()
				withhold := h.withhold
				if withhold {
					h.withheld++
					h.signal()
				}
				h.mu.Unlock()
				if withhold {
					continue
				}
				reply := cephosd.OSDPing{FSID: h.fsid, MapEpoch: h.epoch(), Op: cephosd.OSDPingReply, PingStamp: m.Ping.PingStamp,
					UpFrom: h.upFrom(), MonoPingStamp: m.Ping.MonoPingStamp, MonoSendStamp: cephosd.Span{Seconds: int32(time.Since(h.start) / time.Second), Nanoseconds: int32(time.Since(h.start) % time.Second)},
					DeltaUB: &cephosd.Span{}, Padding: osd.HeartbeatPadding(2000)}
				if err := s.SendPing(ctx, reply); err != nil {
					continue
				}
				h.mu.Lock()
				h.pings++
				h.signal()
				h.mu.Unlock()
			}
		}()
	}
}

// until returns once ok holds under h.mu or the bound passes.
func (h *heartbeatServer) until(t *testing.T, bound time.Duration, what string, ok func() bool) {
	t.Helper()
	timer := time.NewTimer(bound)
	defer timer.Stop()
	for {
		h.mu.Lock()
		done, changed := ok(), h.changed
		h.mu.Unlock()
		if done {
			return
		}
		select {
		case <-changed:
		case <-timer.C:
			t.Fatalf("%s channel: %s not seen within %v", h.channel, what, bound)
		}
	}
}

// snapshot returns the session count, answered pings and ended sessions.
func (h *heartbeatServer) snapshot() (sessions, pings, ended int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.sessions), h.pings, len(h.ended)
}

func (h *heartbeatServer) setWithhold(on bool) { h.mu.Lock(); h.withhold = on; h.mu.Unlock() }

// monitorLog drains the OSD role's MON session handles, keeping the newest
// OSDMap epoch, the latest MgrMap and the MOSDMarkMeDown echoes.
type monitorLog struct {
	version        *cephmon.MapVersion
	command        *osd.ControlMessage
	mu             sync.Mutex
	changed        chan struct{}
	newest         uint32
	fullEpoch      uint32
	fullGeneration uint64
	fullFSID       ceph.FSID
	mgr            *presence.ManagerMap
	echoes         []cephosd.OSDMarkMeDown
	types          map[uint16]int
}

func (l *monitorLog) drain(ctx context.Context, daemon *osd.Daemon) {
	for {
		m, err := daemon.Monitor(ctx)
		if err != nil {
			return
		}
		for {
			in, err := m.Next(ctx)
			if err != nil {
				break
			}
			l.mu.Lock()
			l.types[in.Type]++
			if in.MapVersion != nil && in.Transaction == 1 {
				l.version = in.MapVersion
			}
			if in.CommandReply != nil && in.Transaction == 2 {
				l.command = &in
			}
			if batch := in.OSDMap; batch != nil {
				l.newest = max(l.newest, batch.NewestMap)
				for _, full := range batch.FullMaps {
					if len(full.Data) > 0 && full.Epoch > l.fullEpoch {
						l.fullEpoch, l.fullGeneration, l.fullFSID = full.Epoch, m.Generation(), batch.FSID
					}
				}
			}
			if in.MgrMap != nil {
				l.mgr = in.MgrMap
			}
			if in.MarkMeDown != nil {
				l.echoes = append(l.echoes, *in.MarkMeDown)
			}
			close(l.changed)
			l.changed = make(chan struct{})
			l.mu.Unlock()
		}
		if ctx.Err() != nil {
			return
		}
	}
}

func (l *monitorLog) until(t *testing.T, bound time.Duration, what string, ok func() bool) {
	t.Helper()
	timer := time.NewTimer(bound)
	defer timer.Stop()
	for {
		l.mu.Lock()
		done, changed := ok(), l.changed
		l.mu.Unlock()
		if done {
			return
		}
		select {
		case <-changed:
		case <-timer.C:
			t.Fatalf("MON session: %s not seen within %v", what, bound)
		}
	}
}

func (l *monitorLog) epoch() uint32 { l.mu.Lock(); defer l.mu.Unlock(); return l.newest }

// pingOSD sends one PING on s and returns the next follow MOSDPing messages,
// each bounded by 30 seconds.
func pingOSD(t *testing.T, ctx context.Context, s *osd.HeartbeatSession, ping cephosd.OSDPing, follow int) []cephosd.OSDPing {
	t.Helper()
	if err := s.SendPing(ctx, ping); err != nil {
		t.Fatal("ping", err)
	}
	var out []cephosd.OSDPing
	for len(out) < follow {
		bounded, cancel := context.WithTimeout(ctx, 30*time.Second)
		m, err := s.Next(bounded)
		cancel()
		if err != nil {
			t.Fatalf("after ping %v: %v (received %v)", ping.PingStamp, err, out)
		}
		if m.Ping != nil {
			out = append(out, *m.Ping)
		}
	}
	return out
}

// sleepUntil returns at the given time or fails when ctx ends first.
func sleepUntil(t *testing.T, ctx context.Context, at time.Time) {
	t.Helper()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-time.After(time.Until(at)):
	}
}

// TestCephOSDRoleControlIntegration runs a Go OSD daemon (osd.Dial) for
// an extra OSD identity on the disposable one-OSD fixture and correlates
// every step with the native cluster, the stock osd.0 and MGR and the MON's
// own log, read through the fixture's osd-role-mon-log control. The test
// owns its configuration changes (`config set` of options the database did
// not hold, removed again) and runs alone (capability osd-role-control).
//
// Identity. The test creates osd.<id> with `osd new` (a fresh UUID) and an
// osd.<id> key, and binds four listeners on the host address the fixture's
// daemons reach: public and cluster listeners (ListenPeers) and back and
// front heartbeat listeners (ListenHeartbeat).
//
// Before the first boot on the profile-osd session, two independent
// osd dumps bracket the newest osdmap version in the MON reply. The
// oldest must be positive and the fsid command must return this cluster's
// identity. Both replies must carry the requested TIDs.
//
// Boot refusals. The MON ignores a refused MOSDBoot without a reply
// (OSDMonitor::preprocess_boot), so each refusal is a new MON log line and
// the OSD stays down in the native map: a daemon whose key has only mon
// "allow r" (insufficient caps; the key then gets "allow profile osd" and a
// new daemon is dialed), a superblock with another cluster FSID, osd.0's
// feature bits without the required server bit (31 for Tentacle, 49 for
// Umbrella) and then without the shared incarnation bit 57, and a superblock with another OSD UUID (with
// debug_mon 7 while it is sent).
//
// Boot. The daemon authenticates as osd.<id>, presents the public address
// vector, subscribes to osdmap, mgrmap and osd_pg_creates and receives
// MOSDMap 4/3 batches. Starting at zero requests a full map. Check the
// negotiated choose-args and map encoding bits, session, FSID, epoch and
// nonempty opaque payload. Its MOSDBoot carries a superblock for the
// cluster FSID and the OSD's UUID, the cluster and heartbeat address
// vectors, the epoch it holds as Paxos version and osd.0's own feature
// bits; the native map must then show osd.<id> up and in with exactly the
// four Go address vectors (the public one taken from the session, as
// preprocess_boot takes it). MOSDAlive with the held epoch must raise the
// native up_thru to it.
//
// MON control. MOSDBeacon with a last_purged_snaps_scrub stamp must appear
// in the native osd_xinfo (prepare_beacon); MOSDFull with NEARFULL must add
// "nearfull" to the OSD's native state and MOSDFull with no bits remove it
// (prepare_full).
//
// Heartbeat with the stock osd.0. Once osd.<id> is up, the stock osd.0
// selects it as a heartbeat peer and connects to the advertised back and
// front addresses: each listener must publish a session whose CLIENT_IDENT
// numeric name is 0, whose ticket is osd.0's (IdentityBound), and whose
// target and local endpoint are that listener's own advertised address,
// so the back session arrived at hb_back_addrs and the front one at
// hb_front_addrs; the test answers every PING with PING_REPLY. With
// debug_heartbeat_testing_span 5 on osd.0, osd.0's dump_osd_network (a tell
// to osd.0) must list the Go replies as fresh back and front entries from
// osd.0 to osd.<id>. In the other direction the daemon dials osd.0's native
// heartbeat_back_addrs and heartbeat_front_addrs with its OSD service
// authorizer, which osd.0's native verifier admits; a PING on each is
// answered by PING_REPLY that echoes its stamps. On the back session a PING
// with another FSID followed by a good one yields the reply to the good one
// first, and osd.0, with an owned debug_osd 20, logs that handle_osd_ping
// dropped the first for its FSID (fixture control osd-role-osd-log).
//
// MGR. Before boot an MMgrOpen on a MGR session to the active MGR of the
// subscribed MgrMap makes the MGR, which has no metadata for the OSD, end
// the session (DaemonServer::handle_open). It queues MMgrConfigure first but
// marks the connection down right after, which discards unwritten output, so
// a configure before the end is accepted, not required. After boot the
// session the MGR keeps must deliver MMgrConfigure and stay up while an
// MMgrReport without counters is sent; an attempt the MGR still ends is
// retried.
// MPGStats with an osd_stat_t of known statfs, hb_peers, up_from, seq and
// commit and apply latencies must then appear in the MGR's `pg dump osds`
// and `osd perf` (ClusterState::ingest_pgstats keeps the stat of an OSD
// that is in).
//
// Failure reports. A Go MOSDFailure about osd.0 (osd.0's public address
// vector, the current epoch) must be logged by the MON as reported failed
// by osd.<id>, and the FLAG_ALIVE one after it as canceled; with the
// default two reporters osd.0 stays up. Then, with
// mon_osd_min_down_reporters 1, the heartbeat listeners withhold their
// replies: the stock osd.0 must report osd.<id> failed and the MON must
// log the report and the failure and mark osd.<id> down, after which
// osd.0 ends its heartbeat sessions to the Go listeners.
//
// Service ticket expiry and disconnects. The fixture's service tickets
// live auth_service_ticket_ttl (12 s), and a stock OSD keeps the previous,
// current and next rotating secret, so after three TTLs the secret a
// session was admitted with has left both verifiers. Before the replies
// are withheld, osd.0's accepted sessions, whose tickets have expired, must
// still deliver pings, and the back session the daemon dialed must still be
// answered. After osd.<id> boots again, osd.0 reconnects to both listeners
// with a ticket of a later rotating secret, which the listeners verify, and
// a new dial to osd.0 with the daemon's renewed ticket is admitted and
// answered.
//
// Down, death and cleanup. MOSDMarkMeDown with request_ack is echoed back,
// decoded, and the native map shows osd.<id> down; osd.0 then drops its
// heartbeat sessions, which both listeners report as ended sessions, and a
// PING carrying an epoch before the down epoch is answered with PING_REPLY
// and YOU_DIED. MOSDMarkMeDead with the down epoch must be logged and set
// the native osd_xinfo dead_epoch (prepare_mark_me_dead).
//
// Heartbeat without membership. A second daemon for an OSD ID that is not
// in the OSDMap (a key with the stock OSD caps, removed afterwards) dials
// osd.0's front heartbeat address and is admitted; its PING is answered
// with PING_REPLY and YOU_DIED (handle_osd_ping: the sender does not
// exist). A connection to the same address whose AUTH_REQUEST carries no
// authorizer is refused with AUTH_BAD_METHOD for CephX.
//
// Public and cluster acceptors. A daemon for an OSD ID outside the OSDMap
// (with its own osd key, then removed) dials the Go public listener with an
// OSD service authorizer from its stock-issued tickets; the listener
// verifies it with the rotating secrets the stock MON gave the Go daemon
// and publishes the peer with its ticket identity after identification.
// The cluster listener refuses the same connector, which lacks UID, at
// identification. No stock peer opens these sessions in part 1.
//
// Closing the daemon closes its listeners and sessions; the identity is
// purged and must be gone from the native map with its key.
//
// Not verified here: MOSDPGTemp, MOSDPGCreated and MOSDPGReadyToMerge,
// which need the Go OSD as a PG's acting primary, beyond their native codec
// vectors (internal/proto/osd/testdata/osd-role-native-provenance.json), a
// separate cluster network (the fixture runs one network, so back and
// front are told apart by endpoint, not network), and IPv6.
//
// Pinned sources: ceph/ceph/blob/v20.2.4/src/mon/OSDMonitor.cc
// (preprocess_boot, prepare_boot, prepare_alive, prepare_beacon,
// preprocess_full, prepare_full, preprocess_failure, prepare_failure,
// check_failure, preprocess_mark_me_down, prepare_mark_me_dead),
// ceph/ceph/blob/v20.2.4/src/osd/OSD.cc (handle_osd_ping, heartbeat_check,
// send_failures, dump_osd_network, maybe_update_heartbeat_peers),
// ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc (handle_open),
// ceph/ceph/blob/v20.2.4/src/mgr/ClusterState.cc (ingest_pgstats),
// ceph/ceph/blob/v20.2.4/src/mon/PGMap.cc (dump_osd_stats,
// dump_osd_perf_stats).
//
//spec:live OSD daemon control and heartbeat
//scenario:row osd-role.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdrolecontrol key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-control
//scenario:row osd-role.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.ceph-umbrella.t-osdrolecontrol key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-control ceph=umbrella
//scenario:row osd-role.aes.ip4.crc.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdrolecontrol key=aes service=aes mode=crc family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-control
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated boots, fails and purges extra OSD identities heartbeated by osd.0 and sets and removes MON and osd.0 options
func TestCephOSDRoleControlIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" || nativeProfile().OSD != "1" {
		t.Skip("requires the disposable one-OSD fixture")
	}
	if testcluster.HostRelay() {
		t.Skip("requires the container runtime: stock daemons cannot dial a listener of a host-native test")
	}
	requireUsableFixture(t, controlDir)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	if !osdRoleAdmitted(t, ctx, controlDir) {
		t.Skip("creating and booting an extra OSD identity requires this test alone with fixture capability osd-role-control")
	}
	base := integrationOptions(t)
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	var restore []func()
	defer func() {
		for i := len(restore) - 1; i >= 0; i-- {
			restore[i]()
		}
	}()
	owned := func(who, name, value string) func() {
		r := osdRoleConfig(t, ctx, admin, who, name, value)
		restore = append(restore, r)
		return r
	}
	ttl := runningServiceTicketTTL(t, ctx, admin)
	before := osdRoleDump(t, ctx, admin)
	fsid := parseUUID(t, before.FSID)
	stock, ok := before.osd(0)
	if !ok || stock.Up != 1 {
		t.Fatal("the stock osd.0 is not up", before.OSDs)
	}
	stockX, ok := before.xinfo(0)
	if !ok || stockX.Features == 0 {
		t.Fatal("osd.0 features are not in the native map")
	}
	osdFeatures := stockX.Features
	// mon/OSDMonitor.cc preprocess_boot requires SERVER_REEF (incarnation
	// 3) on Tentacle and SERVER_SQUID (incarnation 2) on Umbrella.
	bootBit, requiredMask := uint(31), uint64(1<<31|1<<57|1<<28)
	rejectedFeature := func(c osdRoleMONLogCounts) int { return c.Reef }
	if admin.Snapshot().Monitor.MinimumRelease == 21 {
		bootBit, requiredMask = 49, 1<<49|1<<57
		rejectedFeature = func(c osdRoleMONLogCounts) int { return c.Squid }
	}
	if osdFeatures&requiredMask != requiredMask {
		t.Fatalf("osd.0 features %#x lack boot mask %#x", osdFeatures, requiredMask)
	}
	wrongFSID := randomUUID(t)

	// The identity, first with a MON cap that cannot boot.
	uuid := randomUUID(t)
	var created struct {
		ID int `json:"osdid"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd new", "uuid": uuid, "format": "json"}), &created); err != nil || created.ID <= 0 {
		t.Fatal("osd new", err, created)
	}
	id := created.ID
	entity := "osd." + strconv.Itoa(id)
	t.Logf("created %s with UUID %s", entity, uuid)
	purged := false
	purge := func() {
		if purged {
			return
		}
		purged = true
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		if dump := osdRoleDump(t, cleanup, admin); func() bool { e, ok := dump.osd(id); return ok && e.Up == 1 }() {
			adminCommand(t, cleanup, admin, map[string]any{"prefix": "osd down", "ids": []string{strconv.Itoa(id)}})
		}
		// `osd purge` is a MGR command that forwards the MON's hidden
		// `osd purge-actual` (mon/MonCommands.h); the fixture's admin
		// session talks to the MON.
		adminCommand(t, cleanup, admin, map[string]any{"prefix": "osd purge-actual", "id": id, "yes_i_really_mean_it": true})
		if _, ok := osdRoleDump(t, cleanup, admin).osd(id); ok {
			t.Errorf("%s is still in the native map after purge", entity)
		}
	}
	defer purge()
	osdCaps := func(mon string) []string { return []string{"mon", mon, "mgr", "allow profile osd", "osd", "allow *"} }
	var keyring []struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": entity, "caps": osdCaps("allow r"), "format": "json"}), &keyring); err != nil || len(keyring) != 1 {
		t.Fatal("OSD credential", err)
	}
	key, err := ceph.ParseKey(keyring[0].Key)
	if err != nil {
		t.Fatal(err)
	}

	// The host address the fixture reaches, from the MON connection.
	var localMu sync.Mutex
	var host netip.Addr
	dial := func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := base.DialContext(ctx, network, endpoint)
		if err == nil {
			if tcp, ok := conn.LocalAddr().(*net.TCPAddr); ok {
				localMu.Lock()
				if !host.IsValid() {
					host = tcp.AddrPort().Addr().Unmap()
				}
				localMu.Unlock()
			}
		}
		return conn, err
	}
	probe, err := dial(ctx, "tcp", base.Monitors[0])
	if err != nil {
		t.Fatal("reach a MON", err)
	}
	_ = probe.Close()
	localMu.Lock()
	address := host
	localMu.Unlock()
	var nonceBytes [4]byte
	if _, err := rand.Read(nonceBytes[:]); err != nil {
		t.Fatal(err)
	}
	nonce := binary.LittleEndian.Uint32(nonceBytes[:])&0x3fffffff | 1
	bind := func(name string) (net.Listener, ceph.Address) {
		l, err := net.Listen("tcp4", net.JoinHostPort(address.String(), "0"))
		if err != nil {
			t.Fatal(name, err)
		}
		return l, ceph.Address{Type: 2, Nonce: nonce, Endpoint: netip.AddrPortFrom(address, uint16(l.Addr().(*net.TCPAddr).Port))}
	}
	publicListener, public := bind("public")
	defer cleanuptest.Close(publicListener)
	clusterListener, cluster := bind("cluster")
	defer cleanuptest.Close(clusterListener)
	backListener, back := bind("heartbeat back")
	frontListener, front := bind("heartbeat front")
	t.Logf("Go endpoints: public %v cluster %v back %v front %v", public, cluster, back, front)
	daemonOptions := func(entity string, key ceph.Key, public ceph.Address) osd.Options {
		return osd.Options{
			Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode,
			ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), Hostname: "go-osd-role", PublicAddresses: []ceph.Address{public},
			ServiceTicketTTL: ttl, DialContext: dial,
		}
	}
	bootWith := func(held uint32, superblock []byte, features uint64) cephosd.OSDBoot {
		return cephosd.OSDBoot{PaxosVersion: uint64(held), Superblock: superblock,
			HBBackAddrs: []ceph.Address{back}, ClusterAddrs: []ceph.Address{cluster}, HBFrontAddrs: []ceph.Address{front},
			Metadata: map[string]string{"hostname": "go-osd-role", "osd_objectstore": "memstore"}, OSDFeatures: features}
	}
	// refused sends boot through the MON session of d until the MON log
	// shows one more line of the counted kind, then requires the OSD down.
	refused := func(what string, d *osd.Daemon, boot cephosd.OSDBoot, count func(osdRoleMONLogCounts) int) {
		t.Helper()
		was := count(osdRoleMONLog(t, ctx, controlDir, id, wrongFSID))
		send := func() {
			m, err := d.Monitor(ctx)
			if err == nil {
				err = m.SendBoot(ctx, boot)
			}
			if err != nil {
				t.Fatal(what, "boot", err)
			}
		}
		send()
		got := osdRoleMONLogUntil(t, ctx, controlDir, id, wrongFSID, time.Minute, what+" refusal", func(c osdRoleMONLogCounts) bool { return count(c) > was }, send)
		if e, ok := osdRoleDump(t, ctx, admin).osd(id); !ok || e.Up != 0 {
			t.Fatalf("%s: %s is up after a refused boot", what, entity)
		}
		t.Logf("%s: boot refused (MON log count %d -> %d), %s still down", what, was, count(got), entity)
	}

	// Refusal: insufficient MON caps.
	weak, err := osd.Dial(ctx, daemonOptions(entity, key, public))
	if err != nil {
		t.Fatal("daemon with mon \"allow r\"", err)
	}
	refused("mon caps \"allow r\"", weak, bootWith(before.Epoch, encodeTestSuperblock(fsid, parseUUID(t, uuid), int32(id), before.Epoch), osdFeatures),
		func(c osdRoleMONLogCounts) int { return c.Caps })
	_ = weak.Close()
	adminCommand(t, ctx, admin, map[string]any{"prefix": "auth caps", "entity": entity, "caps": osdCaps("allow profile osd")})

	daemon, err := osd.Dial(ctx, daemonOptions(entity, key, public))
	if err != nil {
		_ = backListener.Close()
		_ = frontListener.Close()
		t.Fatal(err)
	}
	closed := false
	closeDaemon := func() {
		if !closed {
			closed = true
			_ = daemon.Close()
		}
	}
	defer closeDaemon()
	if got := daemon.Identity(); got.Entity != entity || got.ID != int32(id) || got.FSID.String() != before.FSID {
		t.Fatal("daemon identity", got)
	}
	if _, err := daemon.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal("rotating OSD secrets", err)
	}
	log := &monitorLog{changed: make(chan struct{}), types: map[uint16]int{}}
	drainCtx, stopDrain := context.WithCancel(ctx)
	defer stopDrain()
	go log.drain(drainCtx, daemon)
	// mon returns a handle on the daemon's current MON session.
	mon := func() *osd.MonitorSession {
		t.Helper()
		m, err := daemon.Monitor(ctx)
		if err != nil {
			t.Fatal("MON session", err)
		}
		return m
	}
	monitor := mon()
	low := osdRoleDump(t, ctx, admin).Epoch
	if err := monitor.QueryMapVersion(ctx, 1, "osdmap"); err != nil {
		t.Fatal(err)
	}
	if err := monitor.SendCommand(ctx, 2, []string{`{"prefix":"fsid"}`}, nil); err != nil {
		t.Fatal(err)
	}
	log.until(t, time.Minute, "preboot version and command replies", func() bool { return log.version != nil && log.command != nil })
	log.mu.Lock()
	version, cmd := *log.version, log.command
	log.mu.Unlock()
	checkDaemonRange(t, "osdmap", version, low, osdRoleDump(t, ctx, admin).Epoch)
	if cmd.CommandReply.Result != 0 || !strings.Contains(string(cmd.Data), before.FSID) {
		t.Fatalf("preboot command %+v output %q", cmd.CommandReply, cmd.Data)
	}
	const mapFeatures = 1<<ceph.FeatureCrushChooseArgs | 1<<ceph.FeatureOSDMapEnc
	if monitor.Features()&mapFeatures != mapFeatures {
		t.Fatalf("MON features %#x lack required map bits %#x", monitor.Features(), mapFeatures)
	}
	if err := monitor.Subscribe(ctx, []cephmon.SubscribeItem{{What: "osdmap"}, {What: "mgrmap"}, {What: "osd_pg_creates"}}); err != nil {
		t.Fatal(err)
	}
	log.until(t, time.Minute, "a full OSDMap and a MgrMap", func() bool {
		return uint64(log.fullEpoch) >= version.Newest && log.fullGeneration == monitor.Generation() && log.fullFSID == fsid && log.mgr != nil && log.mgr.Available
	})
	log.mu.Lock()
	fullEpoch, types := log.fullEpoch, maps.Clone(log.types)
	log.mu.Unlock()
	t.Logf("MON session generation %d features %#x; full OSDMap epoch %d; message types %v", monitor.Generation(), monitor.Features(), fullEpoch, types)

	// Refusals: cluster FSID, boot feature mask, OSD UUID.
	held := log.epoch()
	superblock := encodeTestSuperblock(fsid, parseUUID(t, uuid), int32(id), held)
	refused("cluster FSID "+wrongFSID, daemon, bootWith(held, encodeTestSuperblock(parseUUID(t, wrongFSID), parseUUID(t, uuid), int32(id), held), osdFeatures),
		func(c osdRoleMONLogCounts) int { return c.FSID })
	for _, bit := range []uint{bootBit, 57} {
		refused(fmt.Sprintf("features without bit %d", bit), daemon, bootWith(held, superblock, osdFeatures&^(1<<bit)), rejectedFeature)
	}
	restoreDebug := owned("mon", "debug_mon", "7")
	refused("another OSD UUID", daemon, bootWith(held, encodeTestSuperblock(fsid, parseUUID(t, randomUUID(t)), int32(id), held), osdFeatures),
		func(c osdRoleMONLogCounts) int { return c.UUID })
	restoreDebug()

	// Heartbeat listeners.
	start := time.Now()
	var upFromValue uint32
	var upMu sync.Mutex
	upFromCached := func() uint32 { upMu.Lock(); defer upMu.Unlock(); return upFromValue }
	servers := map[osd.HeartbeatChannel]*heartbeatServer{}
	listeners := map[osd.HeartbeatChannel]*osd.HeartbeatListener{}
	advertised := map[osd.HeartbeatChannel]ceph.Address{osd.HeartbeatBack: back, osd.HeartbeatFront: front}
	for channel, bound := range map[osd.HeartbeatChannel]net.Listener{osd.HeartbeatBack: backListener, osd.HeartbeatFront: frontListener} {
		l, err := daemon.ListenHeartbeat(osd.HeartbeatListenerOptions{
			Listener: bound, Channel: channel, Addresses: []ceph.Address{advertised[channel]}, ConnectionMode: base.ConnectionMode,
			Authorize: func(_ context.Context, peer osd.HeartbeatIdentity) error {
				if peer.Entity != "osd.0" || peer.PeerID != 0 || !peer.IdentityBound {
					return errors.New("only the stock osd.0 is expected")
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		listeners[channel] = l
		h := &heartbeatServer{channel: channel, changed: make(chan struct{}), epoch: log.epoch, fsid: fsid, upFrom: upFromCached, start: start}
		servers[channel] = h
		go h.serve(ctx, l)
	}

	// Public listener and cluster messenger. Part 1 defines no traffic on
	// them; the test admits only the OSD identities it creates and keeps
	// every published session until the end.
	var peerMu sync.Mutex
	var peerSessions []*osd.PeerSession
	publicPeers, err := daemon.ListenPeers(osd.PeerListenerOptions{
		Listener: publicListener, Addresses: []ceph.Address{public}, ConnectionMode: base.ConnectionMode,
		Authorize: func(_ context.Context, peer osd.PeerIdentity) error {
			if !strings.HasPrefix(peer.Entity, "osd.") || !peer.IdentityBound {
				return errors.New("only an OSD identity of this test is expected")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			s, err := publicPeers.Accept(ctx)
			if err != nil {
				return
			}
			peerMu.Lock()
			peerSessions = append(peerSessions, s)
			peerMu.Unlock()
		}
	}()
	clusterPeers, err := daemon.Cluster(osd.ClusterOptions{
		Listener: clusterListener, Addresses: []ceph.Address{cluster}, ConnectionMode: base.ConnectionMode,
		Authorize: func(_ context.Context, peer osd.ClusterIdentity) error {
			if !strings.HasPrefix(peer.Entity, "osd.") || !peer.IdentityBound {
				return errors.New("only an OSD identity of this test is expected")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			if _, err := clusterPeers.Accept(ctx); err != nil {
				return
			}
		}
	}()

	// The MGR before boot ends the session. DaemonServer::handle_open queues
	// MMgrConfigure and then marks the connection down, which discards what
	// it has not written yet, so a configure may or may not precede the end.
	log.mu.Lock()
	mgrMap := *log.mgr
	log.mu.Unlock()
	early, err := daemon.DialManager(ctx, presence.ManagerDial{GlobalID: mgrMap.ActiveGlobalID, Addresses: mgrMap.ActiveAddresses})
	if err != nil {
		t.Fatal("MGR session before boot", err)
	}
	if err := early.SendOpen(ctx, presence.ManagerOpen{}); err != nil {
		t.Fatal(err)
	}
	bounded, stop := context.WithTimeout(ctx, 30*time.Second)
	var earlyConfigure *mgrservice.Configure
	for {
		m, err := early.Next(bounded)
		if errors.Is(err, osd.ErrPeerExpired) {
			break
		}
		if err != nil || m.MgrConfigure == nil || earlyConfigure != nil {
			stop()
			t.Fatal("MGR kept an OSD session without metadata, or sent more than a configure", m, err)
		}
		earlyConfigure = m.MgrConfigure
	}
	stop()
	if earlyConfigure != nil {
		t.Logf("MGR %d before boot: MMgrConfigure (stats period %v), then the session ended (%v)", mgrMap.ActiveGlobalID, earlyConfigure.StatsPeriod, early.Err())
	} else {
		t.Logf("MGR %d before boot: the session ended before any configure was written (%v)", mgrMap.ActiveGlobalID, early.Err())
	}

	// Boot.
	held = log.epoch()
	if err := mon().SendBoot(ctx, bootWith(held, encodeTestSuperblock(fsid, parseUUID(t, uuid), int32(id), held), osdFeatures)); err != nil {
		t.Fatal("boot", err)
	}
	up := osdRoleUntil(t, ctx, admin, 90*time.Second, entity+" up", func(d nativeOSDRoleDump) bool { e, ok := d.osd(id); return ok && e.Up == 1 })
	self, _ := up.osd(id)
	if self.UUID != uuid || self.In != 1 || !sameOSDAddresses(self.Public.Addrvec, []ceph.Address{public}) || !sameOSDAddresses(self.Cluster.Addrvec, []ceph.Address{cluster}) ||
		!sameOSDAddresses(self.HBBack.Addrvec, []ceph.Address{back}) || !sameOSDAddresses(self.HBFront.Addrvec, []ceph.Address{front}) {
		t.Fatalf("native map entry of %s: %+v", entity, self)
	}
	upMu.Lock()
	upFromValue = self.UpFrom
	upMu.Unlock()
	log.until(t, time.Minute, "the OSDMap that has the OSD up", func() bool { return log.newest >= self.UpFrom })
	t.Logf("%s up and in from epoch %d with the Go address vectors; the session holds epoch %d", entity, self.UpFrom, log.epoch())
	if err := mon().SendAlive(ctx, cephosd.OSDAlive{PaxosVersion: uint64(log.epoch()), Want: log.epoch()}); err != nil {
		t.Fatal("alive", err)
	}
	want := log.epoch()
	osdRoleUntil(t, ctx, admin, 60*time.Second, entity+" up_thru", func(d nativeOSDRoleDump) bool { e, _ := d.osd(id); return e.UpThru >= want })

	// MON control: beacon and full.
	scrub := ceph.UTime{Seconds: uint32(time.Now().Unix())}
	if err := mon().SendBeacon(ctx, cephosd.OSDBeacon{PaxosVersion: uint64(log.epoch()), MinLastEpochClean: log.epoch(), LastPurgedSnapsScrub: scrub, ReportInterval: 600}); err != nil {
		t.Fatal("beacon", err)
	}
	beaconDump := osdRoleUntil(t, ctx, admin, 60*time.Second, entity+" last_purged_snaps_scrub from the beacon", func(d nativeOSDRoleDump) bool {
		x, ok := d.xinfo(id)
		return ok && utimeSeconds(x.LastPurgedSnapsScrub) == int64(scrub.Seconds)
	})
	beaconX, _ := beaconDump.xinfo(id)
	t.Logf("MOSDBeacon: native osd_xinfo last_purged_snaps_scrub %s at epoch %d", beaconX.LastPurgedSnapsScrub, beaconDump.Epoch)
	const stateNearfull = 1 << 5 // CEPH_OSD_NEARFULL, include/rados.h
	for _, state := range []uint32{stateNearfull, 0} {
		if err := mon().SendFull(ctx, cephosd.OSDFull{PaxosVersion: uint64(log.epoch()), MapEpoch: log.epoch(), State: state}); err != nil {
			t.Fatal("full", err)
		}
		fullDump := osdRoleUntil(t, ctx, admin, 60*time.Second, fmt.Sprintf("%s state after MOSDFull %#x", entity, state), func(d nativeOSDRoleDump) bool {
			e, _ := d.osd(id)
			return slices.Contains(e.State, "nearfull") == (state == stateNearfull)
		})
		e, _ := fullDump.osd(id)
		t.Logf("MOSDFull %#x: native state %v at epoch %d", state, e.State, fullDump.Epoch)
	}

	// The stock osd.0 heartbeats the Go endpoints.
	firstSessions := map[osd.HeartbeatChannel]osd.HeartbeatIdentity{}
	for channel, h := range servers {
		h.until(t, 2*time.Minute, "a session from osd.0 answered", func() bool { return len(h.sessions) > 0 && h.pings > 0 })
		h.mu.Lock()
		s := h.sessions[0]
		h.mu.Unlock()
		if s.PeerID != 0 || !s.IdentityBound || s.Entity != "osd.0" || s.Channel != channel || s.Target != advertised[channel] || s.Local != advertised[channel].Endpoint || s.PeerFlags != 1 {
			t.Fatalf("%s session from osd.0: %+v", channel, s)
		}
		firstSessions[channel] = s
		t.Logf("%s: osd.0 (ticket %s secret %d expires %v, caps %q) connected to %v from %v; CLIENT_IDENT addrs %v supported %#x, negotiated %#x",
			channel, s.Entity, s.SecretID, s.TicketExpires.Format(time.RFC3339), s.Caps.Text, s.Target, s.Remote, s.Addresses, s.PeerSupported, s.Features)
	}
	firstSeen := time.Now()

	// osd.0's dump_osd_network lists the Go replies.
	owned("osd.0", "debug_heartbeat_testing_span", "5")
	reader := base
	reader.EnableOSD = true
	readerClient, err := control.Dial(ctx, reader)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(readerClient)
	stockPublic := nativeV2Address(t, stock.Public.Addrvec)
	osd0, err := osdclient.Open(ctx, readerClient, osdclient.Target{ID: 0, Address: fmt.Sprintf("v2:%v/%d", stockPublic.Endpoint, stockPublic.Nonce)})
	if err != nil {
		t.Fatal("open osd.0", err)
	}
	networkDeadline := time.Now().Add(2 * time.Minute)
	for {
		result, err := osd0.Command(ctx, ceph.Command{JSON: []byte(`{"prefix":"dump_osd_network","value":0,"format":"json"}`)})
		if err != nil || result.Code != 0 {
			t.Fatalf("osd.0 dump_osd_network: code %d %q %v", result.Code, result.Message, err)
		}
		var root struct {
			Wrapped *nativePingTimes `json:"network_ping_times"`
			nativePingTimes
		}
		if err := json.Unmarshal(result.Data, &root); err != nil {
			t.Fatalf("osd.0 dump_osd_network: %v (%q)", err, result.Data)
		}
		times := root.nativePingTimes
		if root.Wrapped != nil {
			times = *root.Wrapped
		}
		seen := map[string]bool{}
		for _, e := range times.Entries {
			if e.From == 0 && e.To == id && !e.Stale {
				seen[e.Interface] = true
			}
		}
		if seen["back"] && seen["front"] {
			t.Logf("osd.0 dump_osd_network (threshold %d): %s", times.Threshold, result.Data)
			break
		}
		if !pollAgainOrFail(t, ctx, networkDeadline, 3*time.Second, "OSD network entries") {
			t.Fatalf("osd.0 dump_osd_network has no fresh back and front entries to %s: %s", entity, result.Data)
		}
	}

	// The Go daemon heartbeats osd.0.
	stockNow, _ := osdRoleDump(t, ctx, admin).osd(0)
	dialed := map[osd.HeartbeatChannel]*osd.HeartbeatSession{}
	stockTargets := map[osd.HeartbeatChannel]ceph.Address{osd.HeartbeatBack: nativeV2Address(t, stockNow.HBBack.Addrvec), osd.HeartbeatFront: nativeV2Address(t, stockNow.HBFront.Addrvec)}
	presented := []ceph.Address{{Type: 2, Nonce: nonce, Endpoint: netip.AddrPortFrom(address, 0)}}
	newPing := func(epoch uint32, nanos uint32) cephosd.OSDPing {
		return cephosd.OSDPing{FSID: fsid, MapEpoch: epoch, Op: cephosd.OSDPingPing, PingStamp: ceph.UTime{Seconds: uint32(time.Now().Unix()), Nanoseconds: nanos}, UpFrom: upFromCached(),
			MonoPingStamp: cephosd.Span{Seconds: 1}, MonoSendStamp: cephosd.Span{Seconds: 1}, DeltaUB: &cephosd.Span{}, Padding: osd.HeartbeatPadding(2000)}
	}
	answered := func(what string, s *osd.HeartbeatSession, ping cephosd.OSDPing) cephosd.OSDPing {
		t.Helper()
		replies := pingOSD(t, ctx, s, ping, 1)
		if r := replies[0]; r.Op != cephosd.OSDPingReply || r.PingStamp != ping.PingStamp || r.MonoPingStamp != ping.MonoPingStamp || r.FSID != fsid {
			t.Fatalf("%s: reply from osd.0 %+v", what, r)
		}
		return replies[0]
	}
	for channel, target := range stockTargets {
		s, err := daemon.DialHeartbeat(ctx, channel, 0, target, presented)
		if err != nil {
			t.Fatalf("%s heartbeat to osd.0 at %v: %v", channel, target, err)
		}
		dialed[channel] = s
		ping := newPing(log.epoch(), uint32(channel))
		var dropped func()
		if channel == osd.HeartbeatBack {
			// A ping with another cluster's FSID gets no answer: osd.0
			// answers the ping after it, and its debug_osd 20 line says
			// it dropped this one. osd.0 applies the debug level
			// asynchronously, so the wrong ping is sent again until the
			// line appears; none of them is ever answered.
			was := osdRoleOSDLog(t, ctx, controlDir, id, wrongFSID).BadFSID
			quiet := owned("osd.0", "debug_osd", "20")
			bad := ping
			bad.FSID = parseUUID(t, wrongFSID)
			bad.PingStamp.Nanoseconds = 99
			if err := s.SendPing(ctx, bad); err != nil {
				t.Fatal(err)
			}
			dropped = func() {
				defer quiet()
				deadline := time.Now().Add(time.Minute)
				for {
					got := osdRoleOSDLog(t, ctx, controlDir, id, wrongFSID).BadFSID
					if got > was {
						t.Logf("osd.0 logged dropping the ping with FSID %s from %s (%d -> %d)", wrongFSID, entity, was, got)
						return
					}
					if !pollAgainOrFail(t, ctx, deadline, 3*time.Second, "OSD ping drop") {
						t.Fatalf("osd.0 never logged dropping the ping with FSID %s from %s", wrongFSID, entity)
					}
					if err := s.SendPing(ctx, bad); err != nil {
						t.Fatal(err)
					}
				}
			}
		}
		reply := answered(channel.String(), s, ping)
		if dropped != nil {
			dropped()
		}
		if reply.UpFrom != stockNow.UpFrom {
			t.Fatalf("%s reply from osd.0 up_from %d, native %d", channel, reply.UpFrom, stockNow.UpFrom)
		}
		identity := s.Identity()
		t.Logf("%s: Go dialed osd.0 at %v from %v; PING_REPLY epoch %d up_from %d padding %d", channel, identity.Remote, identity.Local, reply.MapEpoch, reply.UpFrom, reply.Padding)
	}
	dialedAt := time.Now()

	// The MGR after boot keeps the session.
	var mgrSession osd.ManagerSession
	for attempt := 1; mgrSession == nil; attempt++ {
		log.mu.Lock()
		mgrMap = *log.mgr
		log.mu.Unlock()
		s, err := daemon.DialManager(ctx, presence.ManagerDial{GlobalID: mgrMap.ActiveGlobalID, Addresses: mgrMap.ActiveAddresses})
		if err != nil {
			t.Fatal("MGR session after boot", err)
		}
		if err := s.SendOpen(ctx, presence.ManagerOpen{}); err != nil {
			t.Fatal(err)
		}
		// An attempt the MGR ends before it has the boot metadata may lose
		// its configure as before boot; the session the MGR keeps must have
		// delivered one.
		bounded, stop := context.WithTimeout(ctx, 30*time.Second)
		answer, err := s.Next(bounded)
		stop()
		if errors.Is(err, osd.ErrPeerExpired) && attempt < 10 {
			t.Logf("MGR session attempt %d ended before a configure: %v", attempt, err)
			time.Sleep(2 * time.Second)
			continue
		}
		if err != nil || answer.MgrConfigure == nil {
			t.Fatal("MGR answer after boot", answer, err)
		}
		// No counters: the packed buffer is the empty 1/1 envelope.
		if err := s.SendReport(ctx, cephmgr.MgrDaemonReport{DaemonName: strconv.Itoa(id), Packed: []byte{1, 1, 0, 0, 0, 0}}); err != nil && !errors.Is(err, osd.ErrPeerExpired) {
			t.Fatal(err)
		}
		select {
		case <-s.Done():
			t.Logf("MGR session attempt %d ended: %v", attempt, s.Err())
			if attempt == 10 {
				t.Fatal("the MGR never kept the OSD session")
			}
			time.Sleep(2 * time.Second)
		case <-time.After(5 * time.Second):
			mgrSession = s
			t.Logf("MGR %d kept the session of attempt %d (generation %d, features %#x)", mgrMap.ActiveGlobalID, attempt, s.Generation(), s.Features())
		}
	}

	// MPGStats: the MGR's pg dump osds and osd perf show the statistics.
	// The consumer encodes osd_stat_t for the session's features: without
	// OS_PERF_STAT_NS (include/ceph_features.h) the latencies travel in
	// whole milliseconds, which the MGR decodes back to nanoseconds.
	const osPerfStatNS = 1<<17 | 1<<57 | 1<<28
	perfNS := mgrSession.Features()&osPerfStatNS == osPerfStatNS
	total, available, allocated := uint64(64<<30), uint64(60<<30), uint64(1<<30)
	commitNS, applyNS := uint64(7_000_000), uint64(11_000_000)
	seq := uint64(self.UpFrom) << 32
	firstSeq := seq + 1
	statsDeadline := time.Now().Add(2 * time.Minute)
	for observed := false; !observed; {
		seq++
		stat := encodeTestOSDStat(self.UpFrom, seq, []int32{0}, total, available, allocated, commitNS, applyNS, perfNS)
		if err := mgrSession.SendPGStats(ctx, cephmgr.PGStatsData{PaxosVersion: uint64(log.epoch()), FSID: fsid, OSDStat: stat, Epoch: log.epoch()}); err != nil {
			t.Fatal("MPGStats", err)
		}
		sleepUntil(t, ctx, time.Now().Add(3*time.Second))
		stats := nativeOSDStats(t, mgrAdminCommand(t, ctx, admin, map[string]any{"prefix": "pg dump", "dumpcontents": []string{"osds"}, "format": "json"}))
		perfData := mgrAdminCommand(t, ctx, admin, map[string]any{"prefix": "osd perf", "format": "json"})
		perfOK := slices.ContainsFunc(nativeOSDPerfs(t, perfData), func(p nativeOSDPerf) bool {
			return p.ID == id && p.Stats.CommitNS == commitNS && p.Stats.ApplyNS == applyNS
		})
		if i := slices.IndexFunc(stats, func(s nativeOSDStat) bool { return s.OSD == id }); i >= 0 {
			s := stats[i]
			observed = perfOK && s.UpFrom == self.UpFrom && s.Seq >= firstSeq && s.Seq <= seq && s.KB == total>>10 && s.KBAvail == available>>10 &&
				s.Statfs.Total == total && s.Statfs.Available == available && s.Statfs.Allocated == allocated && slices.Equal(s.HBPeers, []int{0}) &&
				s.PerfStat.CommitNS == commitNS && s.PerfStat.ApplyNS == applyNS
			if observed {
				t.Logf("MPGStats (perf stat in nanoseconds: %v): MGR pg dump osds has %s up_from %d seq %d kb %d kb_avail %d statfs %+v hb_peers %v perf %+v; osd perf agrees",
					perfNS, entity, s.UpFrom, s.Seq, s.KB, s.KBAvail, s.Statfs, s.HBPeers, s.PerfStat)
			}
		}
		if !observed && !pollAgain(statsDeadline, 0) {
			t.Fatalf("MGR statistics of %s not seen: pg dump osds %+v; osd perf %s", entity, stats, perfData)
		}
	}

	// A Go failure report about osd.0 and its cancellation.
	counts := osdRoleMONLog(t, ctx, controlDir, id, wrongFSID)
	stockNow, _ = osdRoleDump(t, ctx, admin).osd(0)
	failure := cephosd.OSDFailure{PaxosVersion: uint64(log.epoch()), FSID: fsid, TargetOSD: 0, TargetAddrs: nativeOSDAddresses(t, stockNow.Public.Addrvec),
		Epoch: log.epoch(), Flags: cephosd.OSDFailureFailed, FailedFor: 1}
	if err := mon().SendFailure(ctx, failure); err != nil {
		t.Fatal("failure", err)
	}
	reported := osdRoleMONLogUntil(t, ctx, controlDir, id, wrongFSID, time.Minute, "osd.0 reported failed by "+entity, func(c osdRoleMONLogCounts) bool { return c.Reported > counts.Reported }, nil)
	failure.Flags, failure.FailedFor, failure.Epoch = cephosd.OSDFailureAlive, 0, log.epoch()
	if err := mon().SendFailure(ctx, failure); err != nil {
		t.Fatal("failure cancellation", err)
	}
	canceled := osdRoleMONLogUntil(t, ctx, controlDir, id, wrongFSID, time.Minute, "osd.0 failure report canceled by "+entity, func(c osdRoleMONLogCounts) bool { return c.Canceled > counts.Canceled }, nil)
	if e, _ := osdRoleDump(t, ctx, admin).osd(0); e.Up != 1 || e.UpFrom != stockNow.UpFrom {
		t.Fatalf("osd.0 after a canceled report from one reporter: %+v", e)
	}
	t.Logf("MOSDFailure about osd.0: MON logged the report (%d -> %d) and the cancellation (%d -> %d); osd.0 stays up from epoch %d",
		counts.Reported, reported.Reported, counts.Canceled, canceled.Canceled, stockNow.UpFrom)

	// Ticket expiry on live sessions: three TTLs after admission.
	sleepUntil(t, ctx, firstSeen.Add(3*ttl+2*time.Second))
	for channel, h := range servers {
		_, pings, ended := h.snapshot()
		h.until(t, time.Minute, "a ping after the admitting ticket expired", func() bool { return h.pings > pings })
		if _, _, now := h.snapshot(); now != ended {
			t.Fatalf("%s: a session ended before the replies were withheld", channel)
		}
		t.Logf("%s: osd.0's session admitted with secret %d (ticket expired %v) still delivers pings after %v", channel, firstSessions[channel].SecretID,
			firstSessions[channel].TicketExpires.Format(time.RFC3339), time.Since(firstSeen).Round(time.Second))
	}
	sleepUntil(t, ctx, dialedAt.Add(3*ttl+2*time.Second))
	answered("back session dialed before ticket expiry", dialed[osd.HeartbeatBack], newPing(log.epoch(), 3))
	t.Logf("back: the session dialed %v ago is still answered by osd.0", time.Since(dialedAt).Round(time.Second))

	// osd.0 reports the Go OSD failed when its replies are withheld.
	restoreReporters := owned("mon", "mon_osd_min_down_reporters", "1")
	counts = osdRoleMONLog(t, ctx, controlDir, id, wrongFSID)
	endedBefore := map[osd.HeartbeatChannel]int{}
	for channel, h := range servers {
		_, _, endedBefore[channel] = h.snapshot()
		h.setWithhold(true)
	}
	withheld := time.Now()
	failedDump := osdRoleUntil(t, ctx, admin, 3*time.Minute, entity+" marked down after osd.0's failure report", func(d nativeOSDRoleDump) bool {
		e, _ := d.osd(id)
		return e.Up == 0 && e.DownAt > self.UpFrom
	})
	failedEntry, _ := failedDump.osd(id)
	failedLog := osdRoleMONLogUntil(t, ctx, controlDir, id, wrongFSID, time.Minute, entity+" reported failed by osd.0 and failed", func(c osdRoleMONLogCounts) bool {
		return c.ReportedByPeer > counts.ReportedByPeer && c.Failed > counts.Failed
	}, nil)
	restoreReporters()
	for channel, h := range servers {
		h.until(t, 2*time.Minute, "osd.0 dropping its session to the failed OSD", func() bool { return len(h.ended) > endedBefore[channel] })
		h.mu.Lock()
		withheldPings := h.withheld
		h.mu.Unlock()
		h.setWithhold(false)
		t.Logf("%s: %d pings withheld; osd.0 ended its session", channel, withheldPings)
	}
	t.Logf("%s marked down at epoch %d %v after the replies were withheld; MON logged osd.0's report (%d -> %d) and the failure (%d -> %d)",
		entity, failedEntry.DownAt, time.Since(withheld).Round(time.Second), counts.ReportedByPeer, failedLog.ReportedByPeer, counts.Failed, failedLog.Failed)

	// Boot again: osd.0 reconnects with a ticket of a later secret.
	log.until(t, time.Minute, "the OSDMap that has the OSD down", func() bool { return log.newest >= failedEntry.DownAt })
	sessionsBefore := map[osd.HeartbeatChannel]int{}
	for channel, h := range servers {
		sessionsBefore[channel], _, _ = h.snapshot()
	}
	held = log.epoch()
	if err := mon().SendBoot(ctx, bootWith(held, encodeTestSuperblock(fsid, parseUUID(t, uuid), int32(id), held), osdFeatures)); err != nil {
		t.Fatal("second boot", err)
	}
	up = osdRoleUntil(t, ctx, admin, 90*time.Second, entity+" up again", func(d nativeOSDRoleDump) bool {
		e, _ := d.osd(id)
		return e.Up == 1 && e.UpFrom > failedEntry.DownAt
	})
	self, _ = up.osd(id)
	upMu.Lock()
	upFromValue = self.UpFrom
	upMu.Unlock()
	log.until(t, time.Minute, "the OSDMap that has the OSD up again", func() bool { return log.newest >= self.UpFrom })
	for channel, h := range servers {
		h.until(t, 2*time.Minute, "a new session from osd.0 answered", func() bool { return len(h.sessions) > sessionsBefore[channel] && h.pings > 0 })
		h.mu.Lock()
		s := h.sessions[len(h.sessions)-1]
		h.mu.Unlock()
		old := firstSessions[channel]
		if s.Entity != "osd.0" || !s.IdentityBound || s.SecretID <= old.SecretID || !s.TicketExpires.After(old.TicketExpires) || s.Generation == old.Generation {
			t.Fatalf("%s: osd.0 reconnected with %+v after %+v", channel, s, old)
		}
		t.Logf("%s: osd.0 reconnected after the reboot with secret %d (was %d), ticket expiring %v", channel, s.SecretID, old.SecretID, s.TicketExpires.Format(time.RFC3339))
	}
	fresh, err := daemon.DialHeartbeat(ctx, osd.HeartbeatFront, 0, stockTargets[osd.HeartbeatFront], presented)
	if err != nil {
		t.Fatal("front heartbeat to osd.0 with the renewed ticket", err)
	}
	answered("front session dialed with the renewed ticket", fresh, newPing(log.epoch(), 4))
	_ = fresh.Close()
	t.Logf("%s up again from epoch %d; a front session dialed %v after the first is admitted and answered", entity, self.UpFrom, time.Since(dialedAt).Round(time.Second))

	// Down: the echo, the native map, osd.0 drops its sessions, YOU_DIED.
	for channel, h := range servers {
		_, _, endedBefore[channel] = h.snapshot()
	}
	downEpoch := log.epoch()
	if err := mon().SendMarkMeDown(ctx, cephosd.OSDMarkMeDown{PaxosVersion: uint64(downEpoch), FSID: fsid, TargetOSD: int32(id), TargetAddrs: []ceph.Address{public}, Epoch: downEpoch, RequestAck: true}); err != nil {
		t.Fatal("mark me down", err)
	}
	log.until(t, time.Minute, "the MOSDMarkMeDown acknowledgement", func() bool { return len(log.echoes) > 0 })
	log.mu.Lock()
	echo := log.echoes[0]
	log.mu.Unlock()
	// The echo itself requests no acknowledgement (OSDMonitor.cc
	// C_AckMarkedDown).
	if echo.TargetOSD != int32(id) || echo.FSID != fsid || echo.Epoch != downEpoch || echo.RequestAck {
		t.Fatalf("acknowledgement %+v", echo)
	}
	downDump := osdRoleUntil(t, ctx, admin, 60*time.Second, entity+" down", func(d nativeOSDRoleDump) bool {
		e, _ := d.osd(id)
		return e.Up == 0 && e.DownAt > self.UpFrom
	})
	down, _ := downDump.osd(id)
	t.Logf("%s marked down at epoch %d", entity, down.DownAt)
	for channel, h := range servers {
		h.until(t, 2*time.Minute, "osd.0 dropping its session", func() bool { return len(h.ended) > endedBefore[channel] })
		h.mu.Lock()
		cause := h.ended[len(h.ended)-1]
		h.mu.Unlock()
		if !errors.Is(cause, osd.ErrPeerExpired) {
			t.Fatalf("%s session end: %v", channel, cause)
		}
		t.Logf("%s: osd.0 ended its session (%v)", channel, cause)
	}
	stale := newPing(down.DownAt-1, 7)
	got := pingOSD(t, ctx, dialed[osd.HeartbeatFront], stale, 2)
	if got[0].Op != cephosd.OSDPingReply || got[1].Op != cephosd.OSDPingYouDied || got[1].PingStamp != stale.PingStamp {
		t.Fatalf("osd.0 answer to a ping before the down epoch: %+v", got)
	}
	t.Logf("osd.0 answered a ping at epoch %d with PING_REPLY and YOU_DIED (epoch %d)", down.DownAt-1, got[1].MapEpoch)

	// Mark me dead.
	counts = osdRoleMONLog(t, ctx, controlDir, id, wrongFSID)
	if err := mon().SendMarkMeDead(ctx, cephosd.OSDMarkMeDead{PaxosVersion: uint64(log.epoch()), FSID: fsid, TargetOSD: int32(id), Epoch: down.DownAt}); err != nil {
		t.Fatal("mark me dead", err)
	}
	deadDump := osdRoleUntil(t, ctx, admin, 60*time.Second, entity+" dead_epoch", func(d nativeOSDRoleDump) bool { x, _ := d.xinfo(id); return x.DeadEpoch == down.DownAt })
	dead := osdRoleMONLogUntil(t, ctx, controlDir, id, wrongFSID, time.Minute, entity+" marked itself dead", func(c osdRoleMONLogCounts) bool { return c.MarkedDead > counts.MarkedDead }, nil)
	t.Logf("MOSDMarkMeDead: native dead_epoch %d at epoch %d; MON log count %d -> %d", down.DownAt, deadDump.Epoch, counts.MarkedDead, dead.MarkedDead)

	// Heartbeat without membership: an OSD ID not in the OSDMap.
	ghostID := downDump.MaxOSD + 50
	if _, ok := downDump.osd(ghostID); ok {
		t.Fatal("osd", ghostID, "exists")
	}
	ghostEntity := "osd." + strconv.Itoa(ghostID)
	ghostRemoved := false
	removeGhost := func() {
		if ghostRemoved {
			return
		}
		ghostRemoved = true
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		adminCommand(t, cleanup, admin, map[string]any{"prefix": "auth rm", "entity": ghostEntity})
	}
	keyring = nil
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": ghostEntity, "caps": osdCaps("allow profile osd"), "format": "json"}), &keyring); err != nil || len(keyring) != 1 {
		t.Fatal("credential of", ghostEntity, err)
	}
	defer removeGhost()
	ghostKey, err := ceph.ParseKey(keyring[0].Key)
	if err != nil {
		t.Fatal(err)
	}
	ghostPublic := public
	ghostPublic.Nonce = nonce | 0x40000000
	ghost, err := osd.Dial(ctx, daemonOptions(ghostEntity, ghostKey, ghostPublic))
	if err != nil {
		t.Fatal(ghostEntity, "daemon", err)
	}
	ghostSession, err := ghost.DialHeartbeat(ctx, osd.HeartbeatFront, 0, stockTargets[osd.HeartbeatFront], []ceph.Address{{Type: 2, Nonce: ghostPublic.Nonce, Endpoint: netip.AddrPortFrom(address, 0)}})
	if err != nil {
		_ = ghost.Close()
		t.Fatal(ghostEntity, "front heartbeat to osd.0", err)
	}
	// The Go public and cluster acceptors verify the ghost's OSD service
	// authorizer, issued by the stock MON, with the rotating secrets the
	// stock MON gave the Go daemon. The public one publishes it after
	// identification; the cluster one refuses it, because this OSD-shaped
	// connector does not have UID (OSDClusterRequiredFeatures).
	ghostSelf := []ceph.Address{{Type: 2, Nonce: ghostPublic.Nonce, Endpoint: netip.AddrPortFrom(address, 0)}}
	publicPeer, err := ghost.DialHeartbeat(ctx, osd.HeartbeatFront, int32(id), public, ghostSelf)
	if err != nil {
		_ = ghost.Close()
		t.Fatal(ghostEntity, "to the Go public listener", err)
	}
	var published osd.PeerIdentity
	for deadline := time.Now().Add(30 * time.Second); published.Entity == ""; {
		peerMu.Lock()
		for _, s := range peerSessions {
			if s.Identity().Entity == ghostEntity {
				published = s.Identity()
			}
		}
		peerMu.Unlock()
		if published.Entity == "" {
			if !pollAgainContext(ctx, deadline, 200*time.Millisecond) {
				_ = ghost.Close()
				if err := ctx.Err(); err != nil {
					t.Fatal("public listener publication", ghostEntity, err)
				}
				t.Fatal("the Go public listener never published", ghostEntity)
			}
		}
	}
	if published.PeerType != 4 || published.PeerID != uint64(ghostID) || !published.IdentityBound ||
		published.SecretID == 0 || published.Target != public || published.Features&(1<<12) != 0 {
		_ = ghost.Close()
		t.Fatalf("Go public listener identity of %s: %+v", ghostEntity, published)
	}
	t.Logf("Go public listener published %s (stock-issued ticket, secret %d, caps %q, generation %d, features %#x)", ghostEntity, published.SecretID, published.Caps.Text, published.Generation, published.Features)
	_ = publicPeer.Close()
	clusterRefusals := clusterPeers.State().Refused + clusterPeers.State().Failed
	if _, err := ghost.DialHeartbeat(ctx, osd.HeartbeatBack, int32(id), cluster, ghostSelf); err == nil {
		_ = ghost.Close()
		t.Fatal("the Go cluster messenger admitted a peer without UID")
	}
	clusterRefusal, err := clusterPeers.WaitRefusal(ctx, clusterRefusals)
	if err != nil || !clusterRefusal.Refused || clusterRefusal.Entity != ghostEntity || clusterRefusal.Stage != "session identification" {
		_ = ghost.Close()
		t.Fatalf("Go cluster messenger refusal of %s: %+v %v", ghostEntity, clusterRefusal, err)
	}
	t.Logf("Go cluster messenger refused %s at %s: %s", ghostEntity, clusterRefusal.Stage, clusterRefusal.Reason)

	ghostPing := newPing(log.epoch(), 8)
	got = pingOSD(t, ctx, ghostSession, ghostPing, 2)
	if got[0].Op != cephosd.OSDPingReply || got[1].Op != cephosd.OSDPingYouDied || got[1].PingStamp != ghostPing.PingStamp {
		_ = ghost.Close()
		t.Fatalf("osd.0 answer to %s, which is not in its OSDMap: %+v", ghostEntity, got)
	}
	_ = ghost.Close()
	removeGhost()
	t.Logf("%s (not in the OSDMap) was admitted by osd.0 and answered with PING_REPLY and YOU_DIED (epoch %d)", ghostEntity, got[1].MapEpoch)

	// A heartbeat connection without an authorizer is refused.
	raw, err := base.DialContext(ctx, "tcp", stockTargets[osd.HeartbeatFront].Endpoint.String())
	if err != nil {
		t.Fatal("reach osd.0's front heartbeat address", err)
	}
	mode := messenger.SecureMode
	if base.ConnectionMode == messenger.CRCMode {
		mode = messenger.CRCMode
	}
	_, err = policy.HandshakeDaemon(ctx, raw, policy.DialOptions{Target: stockTargets[osd.HeartbeatFront],
		Role:    4,
		PeerID:  policy.PeerID(0),
		Auth:    emptyAuthorizer{},
		Mode:    mode,
		Limit:   16 << 20,
		Timeout: 30 * time.Second}, policy.DaemonIdentity{EntityType: 4, ID: uint64(id), Addresses: presented, Supported: policy.OSDHeartbeatFeatures, Required: messenger.RequiredFeatures})
	var refusal *ceph.AuthenticationError
	if !errors.As(err, &refusal) || refusal.Method != 2 || refusal.Code >= 0 {
		t.Fatalf("osd.0 answer to a heartbeat connection without an authorizer: %v", err)
	}
	t.Logf("osd.0 refused a heartbeat connection without an authorizer: %v", err)

	// Cleanup: the daemon's Close ends everything it owns.
	closeDaemon()
	for channel, l := range listeners {
		if state := l.State(); !state.Closed {
			t.Fatalf("%s listener outlived the daemon: %+v", channel, state)
		}
	}
	if state := publicPeers.State(); !state.Closed || state.Peers != 0 {
		t.Fatalf("public listener outlived the daemon: %+v", state)
	}
	if state := clusterPeers.State(); !state.Closed {
		t.Fatalf("cluster messenger outlived the daemon: %+v", state)
	}
	peerMu.Lock()
	for _, s := range peerSessions {
		select {
		case <-s.Done():
		default:
			t.Fatalf("public session of %s outlived the daemon", s.Identity().Entity)
		}
	}
	peerMu.Unlock()
	for channel, s := range dialed {
		select {
		case <-s.Done():
		default:
			t.Fatalf("%s heartbeat session outlived the daemon", channel)
		}
	}
	select {
	case <-mgrSession.Done():
	default:
		t.Fatal("MGR session outlived the daemon")
	}
	purge()
	for _, name := range []string{entity, ghostEntity} {
		result, err := admin.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"auth get","entity":"` + name + `"}`)})
		// MonCommand returns a nonzero code also as its error; the key must
		// be gone (ENOENT).
		if result.Code != -2 {
			t.Fatalf("%s key after cleanup: code %d %v", name, result.Code, err)
		}
	}
}

func checkDaemonRange(t *testing.T, name string, v cephmon.MapVersion, low, high uint32) {
	t.Helper()
	if low == 0 || v.Newest < uint64(low) || v.Newest > uint64(high) || v.Oldest == 0 || v.Oldest > v.Newest {
		t.Fatalf("%s version range %+v outside dump epochs %d..%d", name, v, low, high)
	}
	t.Logf("%s version range %+v, dump epochs %d..%d", name, v, low, high)
}
