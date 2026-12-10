package clienttest

import (
	"bytes"
	"encoding/binary"

	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// TransportFeatures is a Peer.Payload that adds mask to the supported and
// required features of a synthetic ServerIdent and passes every other frame
// unchanged. These synthetic peers prove concurrency and control policy, not
// native Ceph interop.
func TransportFeatures(tag transport.Tag, p []byte, mask uint64) []byte {
	if tag != transport.ServerIdent {
		return p
	}
	// Synthetic ServerIdent ends with id,global_seq,supported,required,
	// reconnect_seq,flags. Both client admission and server requirements are
	// explicit in this synthetic profile; live acceptance is tested separately.
	copy := bytes.Clone(p)
	at := len(copy) - 32
	binary.LittleEndian.PutUint64(copy[at:at+8], binary.LittleEndian.Uint64(copy[at:at+8])|mask)
	at += 8
	binary.LittleEndian.PutUint64(copy[at:at+8], binary.LittleEndian.Uint64(copy[at:at+8])|mask)
	return copy
}

// MapSend is one message a synthetic MON map peer sends and its result.
type MapSend struct {
	Message message.Message
	Result  chan error
}
