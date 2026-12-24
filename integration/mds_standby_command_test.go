package integration_test

import (
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephMDSStandbyCommandIntegration compares version with unmounted
// libcephfs mds_command by GID, using identical JSON, binary input and
// credentials. Stock fs dump checks the full map at the selected epoch.
// The disposable cluster owns both filesystems, the daemons and the key.
// This covers secure IPv4 on Tentacle, without promotion or reply loss.
//
//spec:live MDS/CephFS transport
//scenario:row mds.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mdsstandbycommand key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=full-fsmap
//scenario:covers CLIENT to MDS/CephFS
//fixture:isolated creates two filesystems and a dedicated command identity
func TestCephMDSStandbyCommandIntegration(t *testing.T) {
	dir := stockFixture(t, false)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	request := func(name string, result any, args ...string) {
		t.Helper()
		if err := testcluster.RequestControl(ctx, dir, name, name+"-completed", args...); err != nil {
			t.Fatal(name, err)
		}
		if result != nil {
			if err := readMDSFreshJSON(filepath.Join(dir, name+".json"), result); err != nil {
				t.Fatal(err)
			}
		}
	}
	var admitted bool
	request("full-fsmap", &admitted, "admission")
	if !admitted {
		t.Skip("requires the isolated full-fsmap fixture")
	}
	request("full-fsmap", nil, "start")
	var native nativeMDSCommandReceipt
	request("standby-command", &native)
	if !native.Complete || native.GlobalID == 0 || native.Identity != "client.standby-command" || native.Code != 0 || native.DataHex == "" || native.CommandJSON != `{"prefix":"version","format":"json"}` || native.InputHex != "00ff6d647300" {
		t.Fatal("invalid native standby version result", native.Code)
	}
	options := integrationOptions(t)
	key, err := os.ReadFile(filepath.Join(dir, "standby-command.key"))
	if err != nil {
		t.Fatal(err)
	}
	options.Key, err = ceph.ParseKey(string(key))
	if err != nil {
		t.Fatal(err)
	}
	options.Identity = native.Identity
	options.EnableMDSMaps, options.EnableMDS = true, true
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	stream, err := mds.WatchFSMap(ctx, c, mds.FSMapOptions{Once: true})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(stream)
	u, err := stream.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var dump fullMapDump
	request("full-fsmap", &dump, "dump", strconv.FormatUint(uint64(u.Epoch), 10))
	compareFullMap(t, u, dump)
	if len(u.Standbys) != 1 || dump.Standbys[0].State != "up:standby" || u.Standbys[0].GID != native.MDSGID {
		t.Fatal("native standby changed")
	}
	target := mds.StandbyTarget{GID: native.MDSGID}
	for _, a := range u.Standbys[0].Addresses {
		if a.Type == 2 {
			target.Address = a
			break
		}
	}
	input, err := hex.DecodeString(native.InputHex)
	if err != nil {
		t.Fatal(err)
	}
	got, err := u.StandbyCommand(ctx, c, target, ceph.Command{JSON: []byte(native.CommandJSON), Input: input})
	if err != nil {
		t.Fatal(err)
	}
	if got.Target != target || got.Epoch != u.Epoch || got.GlobalID == 0 || got.GlobalID == native.GlobalID || got.Transaction == 0 || got.ConnectionGeneration == 0 || got.Code != native.Code || got.Message != native.Status || hex.EncodeToString(got.Data) != native.DataHex {
		t.Fatal("standby identity or raw reply differs from libcephfs")
	}
	t.Logf("standby GID %d at epoch %d matched libcephfs code %d, status and %d output bytes", target.GID, u.Epoch, got.Code, len(got.Data))
}
