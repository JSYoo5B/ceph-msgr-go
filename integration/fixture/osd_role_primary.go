package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/testcontainers/testcontainers-go"
)

var capOSDPrimary = defineCapability("osd-primary",
	"boot a Go primary with stock replicas on disposable pools under a private CRUSH root",
	"OSD=1 OSD_REPLICAS=3 OSD_STORE=bluestore OSD_PROFILE=legacy-v6 RUNTIME=container", nil)

const primaryAdmissionFile = "osd-primary-admission.json"

var _ = collectDiagnosticFiles(primaryAdmissionFile)
var _ = defineRequestControl("osd-primary-admission", controlAfterRanked, (*fixtureCluster).primaryAdmission)

func (c *fixtureCluster) primaryAdmission(_ context.Context, out string, fields []string) error {
	return c.writeOSDRoleAdmission(out, fields, capOSDPrimary, primaryAdmissionFile)
}

var _ = defineRequestControl("primary-read", controlAfterRanked, (*fixtureCluster).primaryRead)
var _ = collectDiagnosticFiles("primary-read.bin")

// primaryRead mounts a private copy of the stock replica and reads its
// only test object with the native ObjectStore tool, outside Messenger.
func (c *fixtureCluster) primaryRead(ctx context.Context, out string, fields []string) (result error) {
	if !c.profile.admits(capOSDPrimary) || len(fields) != 2 {
		return errors.New("invalid primary read")
	}
	pool, err := strconv.ParseUint(fields[1], 10, 63)
	if err != nil || pool == 0 {
		return errors.New("invalid primary pool")
	}
	osds, err := c.cluster.OSDs(ctx)
	if err != nil {
		return err
	}
	engine := &dockerShardHistory{cluster: c, containers: map[int]testcontainers.Container{}}
	for _, d := range osds {
		engine.containers[d.ID] = d.Container
	}
	engine.docker, err = testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, engine.docker.Close()) }()
	var data []byte
	fail := func(step string, err error) { result = errors.Join(result, fmt.Errorf("%s: %w", step, err)) }
	withShardStoreCopy(ctx, engine, 0, &shardStoreCopy{}, fail, func(reader shardHistoryReader) {
		call, cancel := context.WithTimeout(ctx, shardHistoryToolBudget)
		defer cancel()
		code, _, stderr, e := reader.run(call, shardBytesToolArgv(0, fmt.Sprintf("%d.0", pool), "primary-write", "get-bytes", shardBytesPath), 4096)
		if code != 0 || e != nil {
			fail("get-bytes", fmt.Errorf("exit %d %s %v", code, stderr, e))
			return
		}
		code, data, e = shardBytesRead(call, reader)
		if code != 0 || e != nil {
			fail("read", fmt.Errorf("exit %d %v", code, e))
		}
	})
	if result != nil {
		return result
	}
	return publishAckData(out, "primary-read.bin", data)
}
