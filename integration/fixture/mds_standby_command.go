package main

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

var _ = defineRequestControl("standby-command", controlAfterRanked, (*fixtureCluster).controlStandbyCommand)
var _ = collectDiagnosticFiles("standby-command.json")

// Run only the fixed version query on the full-map fixture's own standby.
// Both clients use the same disposable identity. Its key files stay private.
func (c *fixtureCluster) controlStandbyCommand(ctx context.Context, out string, fields []string) error {
	fs := c.fullFSMap.target
	if len(fields) != 1 || !c.profile.admits(capFullFSMap) || fs == nil || c.fullFSMap.failed {
		return errors.New("standby command requires the owned full map fixture")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	status, err := fs.MDSStatus(ctx)
	if err != nil {
		return err
	}
	if len(status.Standby) != 1 || !status.Standby[0].Owned || status.Standby[0].GID == 0 || status.Standby[0].State != "up:standby" {
		return errors.New("expected one owned standby")
	}
	gid := status.Standby[0].GID
	client, err := c.cluster.CreateClient(ctx, "standby-command", mdsCommandsCaps())
	if err != nil {
		return err
	}
	ring, err := connectionKeyring(client.ConnectionConfig())
	if err != nil {
		return err
	}
	key, err := mdsSessionsKeyringSecret(ring)
	if err != nil {
		return err
	}
	if err := publishFile(out, "standby-command.key", []byte(key), 0600); err != nil {
		return err
	}
	if err := publishFile(out, "standby-command.keyring", ring, 0600); err != nil {
		return err
	}
	result := mdsNativeCommandResult{MDSGID: gid, Identity: "client.standby-command", Command: mdsCommandVersionJSON, Input: mdsCommandInputHex}
	process, err := c.cluster.RunNativeCommand(ctx, c.Container, ceph.NativeCommand{Argv: []string{"python3", "-c", mdsNativeCommandPython, result.Identity, "/out/standby-command.keyring", strconv.FormatUint(gid, 10), result.Command}, Timeout: 30 * time.Second, MaxStdout: 64 << 10, MaxStderr: 4096, Label: "standby version"})
	if err != nil || !process.Complete() || process.ExitCode != 0 {
		return errors.Join(err, errors.New("incomplete native standby command"))
	}
	if err := decodeMDSNativeCommandOutput(process.Stdout, &result); err != nil {
		return err
	}
	result.Complete = true
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return publishAckData(out, "standby-command.json", data)
}
