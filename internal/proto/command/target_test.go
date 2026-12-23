package command

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestTargetReplyRefusals(t *testing.T) {
	valid, err := CommandReplyFor(ceph.TellCommandMessage, 1, ceph.Result{Data: []byte("raw")}, 4096)
	if err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*message.Message){
		"type":    func(m *message.Message) { m.Type = 0 },
		"version": func(m *message.Message) { m.Version++ },
		"compat":  func(m *message.Message) { m.CompatVersion++ },
		"middle":  func(m *message.Message) { m.Middle = []byte{1} },
		"limit":   func(m *message.Message) { m.Front = make([]byte, 4096) },
		"body":    func(m *message.Message) { m.Front = nil },
	} {
		m := valid
		change(&m)
		result, err := TargetReply(m, 4096)
		if err == nil || string(result.Data) != "raw" {
			t.Errorf("%s: %+v %v", name, result, err)
		}
	}
}
