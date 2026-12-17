package mon

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestClientRequestsMatchMONHeaders(t *testing.T) {
	if _, err := DecodeMonTellCommand(command.TellCommand(ceph.FSID{1}, nil, nil), 0); err != nil {
		t.Fatal(err)
	}
	if err := DecodeMonGetMap(GetMonMap(), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeMonGetOSDMap(GetOSDMaps(1, 2, 3, 4), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeMonGetVersion(MonGetVersion(1, "osdmap"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeMonCommandRequest(command.MonCommand(ceph.FSID{1}, []string{"status"}, nil), 0); err != nil {
		t.Fatal(err)
	}
}
func TestCodecFrameCausesAndDefaultLimit(t *testing.T) {
	m := command.MgrCommand(ceph.FSID{1}, []string{"status"}, nil)
	if _, err := command.DecodeMgrCommandRequest(m, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeMonPingReply(nil, 0); err != nil {
		t.Fatal(err)
	}
	_, mgrErr := command.DecodeMgrCommandRequest(m, 1)
	for _, err := range []error{mgrErr, DecodeMonGetMap(GetMonMap(), 1)} {
		if !errors.Is(err, wire.ErrLimit) || !errors.Is(err, message.ErrFrame) {
			t.Fatalf("lost frame limit: %v", err)
		}
	}
}
