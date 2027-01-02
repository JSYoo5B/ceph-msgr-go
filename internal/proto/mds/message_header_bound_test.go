package mds

import (
	"testing"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestBoundedEncodersCountTheMessageHeader(t *testing.T) {
	caps := cephmds.Caps{Op: cephmds.CapOpGrant, Xattrs: []byte{1, 2, 3}}
	for name, formats := range map[string]ClientFormats{"Quincy": {Caps11: true}, "current": {}} {
		prototest.CheckFrameLimit(t, name+"/caps", func(limit uint32) (message.Message, error) {
			return formats.EncodeServerCaps(caps, 0, serverTestFeatures, limit)
		})
		prototest.CheckFrameLimit(t, name+"/outbound", func(limit uint32) (message.Message, error) {
			return formats.EncodeClientOutbound(cephmds.ClientOutbound{Caps: &caps}, serverTestFeatures, limit)
		})
	}
	prototest.CheckFrameLimit(t, "beacon", func(limit uint32) (message.Message, error) {
		return EncodeBeacon(testBeacon(cephmds.StateBoot), limit)
	})
}
