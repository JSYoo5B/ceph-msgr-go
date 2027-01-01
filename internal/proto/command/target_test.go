package command

import (
	"errors"
	"io"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestTargetReplyRefusals(t *testing.T) {
	valid, err := CommandReplyFor(ceph.TellCommandMessage, 1, ceph.Result{Data: []byte("raw")}, 4096)
	if err != nil {
		t.Fatal(err)
	}
	limit := uint32(valid.FrameSize())
	if got, err := TargetReply(valid, limit); err != nil || string(got.Data) != "raw" {
		t.Fatal(got, err)
	}
	for name, tc := range map[string]struct {
		change func(*message.Message)
		want   error
	}{
		"type":    {func(m *message.Message) { m.Type = 0 }, wire.ErrVersion},
		"version": {func(m *message.Message) { m.Version++ }, wire.ErrVersion},
		"compat":  {func(m *message.Message) { m.CompatVersion++ }, wire.ErrVersion},
		"middle":  {func(m *message.Message) { m.Middle = []byte{1} }, message.ErrFrame},
		"limit":   {func(m *message.Message) { m.Data = []byte("raw+") }, wire.ErrLimit},
		"body":    {func(m *message.Message) { m.Front = nil }, io.ErrUnexpectedEOF},
	} {
		m := valid
		tc.change(&m)
		result, err := TargetReply(m, limit)
		if !errors.Is(err, tc.want) || string(result.Data) != string(m.Data) {
			t.Errorf("%s: %+v %v, want %v", name, result, err, tc.want)
		}
	}
}
