package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// mgrOSDInjectReceipt is the public receipt of one mgr-osd-inject request:
// the admin-socket command's exit code and its bounded output (the daemon's
// JSON answer to config set, no key material).
type mgrOSDInjectReceipt struct {
	Label    string `json:"label"`
	Admitted bool   `json:"admitted"`
	Value    uint64 `json:"value"`
	Code     int    `json:"code"`
	Output   string `json:"output"`
}

// mgrOSDInject answers "<id> <label> <period>": it sets osd.0's
// ms_inject_socket_failures to period (0 disables it) through the daemon's
// own admin socket inside its container. The admin socket is a Unix
// socket, so the command reaches the daemon while its Messenger sockets
// fail, which a MON config change cannot rely on: the OSD learns it over
// its MON session, itself cut by the injection. The value is a daemon-local
// override and replaces mgr-osd-inject.json atomically.
func (c *fixtureCluster) mgrOSDInject(ctx context.Context, out string, fields []string) error {
	if len(fields) != 3 {
		return errors.New("invalid MGR OSD injection request")
	}
	value, err := strconv.ParseUint(fields[2], 10, 32)
	if err != nil {
		return fmt.Errorf("invalid socket failure period %q", fields[2])
	}
	receipt := mgrOSDInjectReceipt{Label: fields[1], Admitted: c.profile.admits(capMgrDaemonControl), Value: value, Code: -1}
	if receipt.Admitted {
		daemon, err := c.daemon(ctx, "osd", "0")
		if err != nil {
			return err
		}
		if err := receipt.setSocketFailures(ctx, daemon, "osd.0", fields[2]); err != nil {
			return err
		}
	}
	data, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	return publishAckData(out, "mgr-osd-inject.json", data)
}

var _ = defineRequestControl("mgr-osd-inject", controlAfterRanked, (*fixtureCluster).mgrOSDInject)

var _ = collectDiagnosticFiles("mgr-osd-inject.json")

// The OSD test judges the exit code from the receipt. The MDS control
// additionally requires success before proceeding to the next phase.
func (r *mgrOSDInjectReceipt) setSocketFailures(ctx context.Context, d testcontainers.Container, name, period string) error {
	call, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	code, stream, err := d.Exec(call, []string{"ceph", "daemon", name, "config", "set", "ms_inject_socket_failures", period}, tcexec.Multiplexed())
	r.Code = code
	if err == nil && stream != nil {
		var data []byte
		data, err = io.ReadAll(io.LimitReader(stream, 4096))
		r.Output = string(data)
	}
	if err != nil {
		return fmt.Errorf("%s admin socket config set: %w", name, err)
	}
	return nil
}
