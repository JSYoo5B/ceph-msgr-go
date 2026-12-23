package integration_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type fullMapDump struct {
	Epoch       uint32
	Standbys    []nativeMDSInfo
	Filesystems []struct {
		ID  int32
		Map struct {
			Name  string `json:"fs_name"`
			Epoch uint32
			Info  map[string]nativeMDSInfo
		} `json:"mdsmap"`
	}
}

func compareFullDaemon(t *testing.T, d cephmds.Daemon, w nativeMDSInfo) {
	t.Helper()
	if d.GID == 0 || d.GID != w.GID || d.Name != w.Name || d.Rank != w.Rank || len(d.Addresses) == 0 || len(d.Addresses) != len(w.Addrs.Addrvec) {
		t.Fatal("daemon identity or address count differs", d.GID, w.GID)
	}
	for i, a := range d.Addresses {
		v := w.Addrs.Addrvec[i]
		if a.Endpoint.String() != v.Addr || a.Nonce != v.Nonce || "v"+strconv.Itoa(int(a.Type)) != v.Type {
			t.Fatal("address differs", a, v)
		}
	}
}

func compareFullMap(t *testing.T, m mds.FSMapUpdate, w fullMapDump) {
	t.Helper()
	if m.SourceGeneration == 0 || len(m.RawFront) < 10 || !bytes.Equal(m.RawFront[4:], m.RawMap) || binary.LittleEndian.Uint32(m.RawFront) != m.Epoch || m.Epoch != w.Epoch || len(m.Filesystems) != 2 || len(w.Filesystems) != 2 || len(m.Standbys) != len(w.Standbys) {
		t.Fatal("FSMap envelope or counts differ", m.Epoch, w.Epoch, len(m.Filesystems), len(m.Standbys))
	}
	for _, fs := range m.Filesystems {
		found := false
		for _, entry := range w.Filesystems {
			if fs.ID != entry.ID {
				continue
			}
			found = true
			if fs.Map.Name != entry.Map.Name || fs.Map.Epoch != entry.Map.Epoch || len(fs.Map.Daemons) != len(entry.Map.Info) {
				t.Fatal("filesystem differs", fs.ID)
			}
			for _, d := range fs.Map.Daemons {
				compareFullDaemon(t, d, entry.Map.Info["gid_"+strconv.FormatUint(d.GID, 10)])
			}
		}
		if !found {
			t.Fatal("unexpected filesystem", fs.ID)
		}
	}
	for i, d := range m.Standbys {
		compareFullDaemon(t, d, w.Standbys[i])
	}
	t.Logf("stock fs dump matched epoch %d, %d filesystems, %d standbys", m.Epoch, len(m.Filesystems), len(m.Standbys))
}

// TestCephFullFSMapIntegration compares a one-time and a continuous MFSMap
// with stock fs dump, then follows the owned standby into active rank zero.
// Both filesystems and all three stock daemons belong to cluster teardown.
//
//spec:live MDS/CephFS transport
//scenario:row mds.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-fullfsmap key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=full-fsmap
//scenario:covers CLIENT to MON/MGR
//fixture:isolated enables multiple filesystems and fails an active MDS
func TestCephFullFSMapIntegration(t *testing.T) {
	dir := stockFixture(t, false)
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	request := func(action string, out any, args ...string) {
		t.Helper()
		if err := testcluster.RequestControl(ctx, dir, "full-fsmap", "full-fsmap-completed", append([]string{action}, args...)...); err != nil {
			t.Fatal(action, err)
		}
		if out != nil {
			data, err := os.ReadFile(filepath.Join(dir, "full-fsmap.json"))
			if err != nil || json.Unmarshal(data, out) != nil {
				t.Fatal("invalid FSMap receipt", action, err)
			}
		}
	}
	var admitted bool
	request("admission", &admitted)
	if !admitted {
		t.Skip("requires the isolated full-fsmap fixture")
	}
	request("start", nil)
	options := integrationOptions(t)
	options.EnableMDSMaps = true
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	once, err := mds.WatchFSMap(ctx, c, mds.FSMapOptions{Once: true})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(once)
	first, err := once.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := once.Next(ctx); !errors.Is(err, io.EOF) {
		t.Fatal("one-time completion", err)
	}
	// Compare the exact epoch, even if the MON has already advanced.
	compare := func(update mds.FSMapUpdate) fullMapDump {
		t.Helper()
		var dump fullMapDump
		request("dump", &dump, strconv.FormatUint(uint64(update.Epoch), 10))
		compareFullMap(t, update, dump)
		return dump
	}
	before := compare(first)
	if len(before.Standbys) != 1 || before.Standbys[0].State != "up:standby" || first.Standbys[0].State != cephmds.StateStandby {
		t.Fatal("expected one standby")
	}
	standby := before.Standbys[0]
	follow, err := mds.WatchFSMap(ctx, c, mds.FSMapOptions{StartEpoch: first.Epoch})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(follow)
	initial, err := follow.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	compare(initial)
	if len(initial.Standbys) != 1 || initial.Standbys[0].GID != standby.GID {
		t.Fatal("standby changed before takeover")
	}
	request("fail", nil)
	last := initial.Epoch
	for {
		update, err := follow.Next(ctx)
		if err != nil || update.Epoch <= last {
			t.Fatal("follow after takeover", update.Epoch, err)
		}
		last = update.Epoch
		for _, fs := range update.Filesystems {
			if fs.Map.Name != "map-second" {
				continue
			}
			for _, d := range fs.Map.Daemons {
				if d.GID != standby.GID || d.Rank != 0 || d.State != cephmds.StateActive {
					continue
				}
				after := compare(update)
				for _, entry := range after.Filesystems {
					if entry.ID == fs.ID && entry.Map.Info["gid_"+strconv.FormatUint(d.GID, 10)].State == "up:active" && d.Name == standby.Name {
						t.Logf("standby GID %d took rank zero at epoch %d", d.GID, last)
						return
					}
				}
				t.Fatal("stock dump did not confirm the standby takeover")
			}
		}
	}
}
