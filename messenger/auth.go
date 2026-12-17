package messenger

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// The messenger runs the msgr2.1 authentication
// frames (AUTH_REQUEST, AUTH_REPLY_MORE, AUTH_REQUEST_MORE, AUTH_DONE,
// AUTH_BAD_METHOD and AUTH_SIGNATURE) and leaves the payloads, the session
// key and the connection secret to a plugin: an Authenticator on the
// connecting side, a Verifier on the accepting side. The repository's
// plugins are CephX (internal/policy over internal/cephx).

// SessionKey signs a handshake transcript for AUTH_SIGNATURE.
type SessionKey interface {
	Signature(transcript []byte) []byte
}

// Authenticator authenticates one connecting side. Method is the
// authentication method offered in AUTH_REQUEST, with Initial's payload;
// More answers each AUTH_REPLY_MORE payload with an AUTH_REQUEST_MORE
// payload; Done consumes the AUTH_DONE global ID and payload and returns
// the session key and the connection secret, which requireSecret (secure
// mode) requires to hold at least 40 bytes. An Authenticator belongs to one
// handshake. Dial reads at most eight authentication response frames,
// including the final AUTH_DONE or AUTH_BAD_METHOD.
type Authenticator interface {
	Method() uint32
	Initial() ([]byte, error)
	More(payload []byte) ([]byte, error)
	Done(globalID uint64, payload []byte, requireSecret bool) (SessionKey, []byte, error)
}

// Verifier authenticates one accepted connection. Method is the
// authentication method it serves: an AUTH_REQUEST naming another method is
// refused with AUTH_BAD_METHOD. Verify consumes the AUTH_REQUEST payload and
// then at most one AUTH_REQUEST_MORE payload, returning the reply payload and
// whether authentication completed (AUTH_DONE) or continues
// (AUTH_REPLY_MORE). An *AuthRefusal error is answered with AUTH_BAD_METHOD
// carrying its code; any other error ends the handshake without a frame.
// Once Verify reports done, Peer, SessionKey and ConnectionSecret (at least
// 40 bytes in secure mode) describe the authenticated peer. A Verifier
// belongs to one handshake and is not used concurrently. Accept calls
// Verify at most twice. The second call must report done to succeed.
// If it requests another round, Accept sends AUTH_REPLY_MORE and fails.
type Verifier interface {
	Method() uint32
	Verify(payload []byte) (reply []byte, done bool, err error)
	Peer() PeerAuth
	SessionKey() SessionKey
	ConnectionSecret() []byte
}

// AuthRefusal is a Verifier's deliberate refusal: the acceptor answers
// AUTH_BAD_METHOD with Code, the method's native result, and ends the
// handshake with Err.
type AuthRefusal struct {
	Code int32
	Err  error
}

func (e *AuthRefusal) Error() string {
	return fmt.Sprintf("ceph messenger: authentication refused with code %d: %v", e.Code, e.Err)
}
func (e *AuthRefusal) Unwrap() error { return e.Err }

// PeerAuth is what a Verifier established about an accepted peer: the
// authenticated entity, its global ID (sent in AUTH_DONE) and the plugin's
// own record of the credentials it verified (for CephX a cephx.PeerTicket),
// which the messenger does not interpret.
type PeerAuth struct {
	Entity      ceph.EntityName
	GlobalID    uint64
	Credentials any
}
