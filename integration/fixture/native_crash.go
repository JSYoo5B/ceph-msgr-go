package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	ctdiagnostics "github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
)

// nativeCrashTimeout bounds the crash metadata read on a control failure.
const nativeCrashTimeout = 20 * time.Second

// A symbol in a backtrace identifies a frame. Even a manager's
// handle_auth_request frame alone cannot identify the signal or cause.
type nativeCrash struct {
	Daemon    string `json:"daemon"`
	Process   string `json:"process,omitempty"`
	CrashID   string `json:"crash_id"`
	Timestamp string `json:"timestamp,omitempty"`
	Frame     string `json:"frame,omitempty"`
}

// nativeCrashes selects owned Ceph daemon crash records. The messenger-oracles
// client container is excluded: its native CLI processes are oracles, not
// fixture daemons.
func nativeCrashes(report *ctdiagnostics.CrashMetadataReport) []nativeCrash {
	if report == nil {
		return nil
	}
	var crashes []nativeCrash
	for _, container := range report.Containers {
		if container.Role == "client" {
			continue
		}
		for _, record := range container.Records {
			crash := nativeCrash{Daemon: record.Entity, Process: record.Process, CrashID: record.CrashID, Timestamp: record.Timestamp}
			if crash.Daemon == "" {
				crash.Daemon = container.Role + "." + container.Name
			}
			for _, frame := range crashBacktrace(record.Fields["backtrace"]) {
				if strings.HasPrefix(frame, "(") {
					crash.Frame = frame
					break
				}
			}
			crashes = append(crashes, crash)
		}
	}
	return crashes
}

// crashBacktrace accepts the provider's kept string list and its JSON form.
func crashBacktrace(value any) []string {
	switch value := value.(type) {
	case []string:
		return value
	case []any:
		var frames []string
		for _, item := range value {
			if frame, ok := item.(string); ok {
				frames = append(frames, frame)
			}
		}
		return frames
	}
	return nil
}

// classifyNativeCrash labels a control failure that coincides with a native
// daemon crash as a native crash fixture error, keeping the original cause.
func classifyNativeCrash(cause error, crashes []nativeCrash) error {
	if cause == nil || len(crashes) == 0 {
		return cause
	}
	var parts []string
	for _, crash := range crashes {
		part := fmt.Sprintf("%s crash %s at %s", crash.Daemon, crash.CrashID, crash.Timestamp)
		if crash.Frame != "" {
			part += " in " + crash.Frame
		}
		parts = append(parts, part)
	}
	return fmt.Errorf("native daemon crash fixture error: %s; control failure: %w", strings.Join(parts, "; "), cause)
}

// classifyControlFailure reads bounded crash metadata from the owned daemons
// and publishes the selected records next to the classified error.
func (c *fixtureCluster) classifyControlFailure(out string, cause error) error {
	if c.cluster == nil {
		return cause
	}
	ctx, cancel := context.WithTimeout(context.Background(), nativeCrashTimeout)
	defer cancel()
	report, err := ctdiagnostics.CollectCrashMetadata(ctx, c.cluster, ctdiagnostics.CrashMetadataConfig{Timeout: nativeCrashTimeout})
	crashes := nativeCrashes(report)
	if err != nil {
		err = fmt.Errorf("collect crash metadata: %w", err)
	}
	var saveErr error
	if len(crashes) != 0 {
		data, encodeErr := json.Marshal(crashes)
		saveErr = encodeErr
		if saveErr == nil {
			saveErr = publishAckData(out, "native-crash.json", data)
		}
	}
	return errors.Join(classifyNativeCrash(cause, crashes), err, saveErr)
}

// saveMetadata collects these public receipts of this
// file's controls when they exist.
var _ = collectDiagnosticFiles(
	"native-crash.json",
)
