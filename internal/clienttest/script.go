package clienttest

import (
	"encoding/json"
	"math"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type Action uint8

const (
	Reply Action = iota
	Ignore
	Deny
	Drop
	Switch
)

// ControlScript selects exact decoded test cases for the control client.
func ControlScript(m message.Message) Action {
	d := wire.NewDecoder(m.Front)
	switch m.Type {
	case ceph.PoolOpMessage, ceph.StatfsMessage, ceph.MonCommandMessage:
		d.U64()
		d.U16()
		d.U64()
	case ceph.MgrCommandMessage, ceph.TellCommandMessage:
	default:
		return Reply
	}
	d.Raw(16)
	switch m.Type {
	case ceph.StatfsMessage:
		if d.Bool() && d.U64() == math.MaxInt64 && d.Done() == nil {
			return Ignore
		}
	case ceph.PoolOpMessage:
		d.U32()
		d.U32()
		d.U64()
		d.U64()
		if d.String() == "block" && d.Err() == nil {
			return Ignore
		}
	default:
		if d.U32() != 1 {
			return Reply
		}
		var command struct{ Prefix string }
		if json.Unmarshal([]byte(d.String()), &command) != nil || d.Done() != nil {
			return Reply
		}
		switch command.Prefix {
		case "deny":
			return Deny
		case "block", "block mutation", "block close", "block-cancel", "block-close":
			return Ignore
		case "drop", "drop mutation":
			return Drop
		case "switch":
			return Switch
		}
	}
	return Reply
}
