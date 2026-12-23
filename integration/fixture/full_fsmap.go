package main

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

var capFullFSMap = defineCapability("full-fsmap", "create two filesystems and fail one owned active MDS once", "OSD=1 OSD_REPLICAS=1 OSD_PROFILE=legacy-v6 MGR_COUNT=2 RUNTIME=container MDS_FRESH=0 RBD=0", nil)
var _ = defineRequestControl("full-fsmap", controlAfterRanked, (*fixtureCluster).controlFullFSMap)
var _ = collectDiagnosticFiles("full-fsmap.json")

// The cluster owns both filesystems, including partial starts, until
// teardown. Never repeat a mutation whose result may be unknown.
type fullFSMapScope struct {
	started, failed bool
	target          *cephfs.Filesystem
}

func (c *fixtureCluster) controlFullFSMap(ctx context.Context, out string, fields []string) error {
	if len(fields) < 2 || len(fields) > 3 || (fields[1] == "dump") != (len(fields) == 3) {
		return errors.New("invalid full FSMap request")
	}
	admitted := c.profile.admits(capFullFSMap)
	if fields[1] == "admission" {
		return publishAckData(out, "full-fsmap.json", []byte(strconv.FormatBool(admitted)))
	}
	if !admitted {
		return errors.New("full FSMap fixture not admitted")
	}
	s := &c.fullFSMap
	call, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	switch fields[1] {
	case "start":
		if s.started {
			return errors.New("duplicate FSMap start")
		}
		s.started = true
		for i, name := range []string{"map-first", "map-second"} {
			cfg := cephFSMirrorFilesystem(name)
			cfg.StandbyMDS = i
			fs, err := cephfs.Start(call, c.cluster, cfg)
			if err != nil {
				return err
			}
			if err := fs.WaitReady(call); err != nil {
				return err
			}
			if i == 1 {
				s.target = fs
			}
		}
		return nil
	case "fail":
		if s.target == nil || s.failed {
			return errors.New("invalid FSMap takeover")
		}
		status, err := s.target.MDSStatus(call)
		if err != nil {
			return err
		}
		if len(status.Active) != 1 || len(status.Standby) != 1 || status.Active[0].GID == 0 {
			return errors.New("expected an owned active and standby")
		}
		s.failed = true
		_, err = c.cluster.Ceph(call, "mds", "fail", strconv.FormatUint(status.Active[0].GID, 10))
		return err
	case "dump":
		epoch, err := strconv.ParseUint(fields[2], 10, 32)
		if err != nil || epoch == 0 {
			return errors.New("invalid FSMap epoch")
		}
		data, err := c.mdsRoleJSON(call, "fs", "dump", strconv.FormatUint(epoch, 10), "--format", "json")
		if err != nil {
			return err
		}
		return publishAckData(out, "full-fsmap.json", data)
	default:
		return errors.New("unknown FSMap action")
	}
}
