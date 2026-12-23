package command

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"

	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TargetObject requires a nonempty string prefix in a command object.
func TargetObject(input []byte) (map[string]json.RawMessage, error) {
	var object map[string]json.RawMessage
	var prefix string
	if err := json.Unmarshal(input, &object); err != nil || object == nil || json.Unmarshal(object["prefix"], &prefix) != nil || strings.TrimSpace(prefix) == "" {
		return nil, errors.New("ceph: command JSON requires a string prefix")
	}

	return object, nil
}

// TargetsPG checks a canonical PG identifier, or its absence for a local tell.
func TargetsPG(object map[string]json.RawMessage, pgid string) bool {
	raw, ok := object["pgid"]
	if pgid == "" {
		return !ok
	}
	var id string
	return ok && json.Unmarshal(raw, &id) == nil && id == pgid
}

// TargetReply retains raw output even when the command envelope or body is invalid.
func TargetReply(reply message.Message, limit uint32) (result ceph.Result, err error) {
	if reply.Type != ceph.TellCommandReplyMessage || reply.Version != 1 || reply.CompatVersion != 1 {
		err = wire.ErrVersion
	} else if len(reply.Middle) != 0 {
		err = message.ErrFrame
	} else if uint64(len(reply.Front))+uint64(len(reply.Middle))+uint64(len(reply.Data))+41 > uint64(limit) {
		err = wire.ErrLimit
	} else {
		result, err = CommandReply(reply, limit)
	}
	if err != nil {
		if result.Data == nil {
			result.Data = append([]byte(nil), reply.Data...)
		}

	}
	return result, err
}
