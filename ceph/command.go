package ceph

import (
	"encoding/json"
	"fmt"
)

// Command is one raw Ceph command. The caller owns its construction and the
// interpretation of the result. Each channel that sends one (MON and MGR
// commands, MON and MGR tells, named MON and MGR tells, OSD and PG commands,
// MDS commands) stands alone: one that works proves nothing about another. An
// unknown outcome is possible only after transmission starts. An
// unavailable or wrong target found before that returns its
// cause, and a daemon's refusal is a completed reply carrying the signed code
// in a CommandError, never retried. No channel has a typed administrative
// API, wildcard target expansion, local admin socket or HTTP module endpoint.
type Command struct {
	// JSON is one Ceph command object with a nonblank string under the
	// case-sensitive key "prefix". Validation precedes byte and slot admission.
	JSON  json.RawMessage
	Input []byte
}

// Result is a received command reply: the binary-capable output, the status
// string and the original server code, which is not translated to a host
// errno. A Result returned with an unknown-outcome error is not a decoded reply;
// at most it retains the raw output of a reply that could not be decoded.
type Result struct {
	Data    []byte
	Message string
	Code    int32
}

// CommandError is returned with a Result whose server code is negative. The
// daemon replied, so the outcome is known: the command reported failure.
type CommandError struct {
	Code    int32
	Message string
}

func (e *CommandError) Error() string {
	return fmt.Sprintf("ceph: command code %d: %s", e.Code, e.Message)
}
