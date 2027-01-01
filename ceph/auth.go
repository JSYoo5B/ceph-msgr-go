package ceph

import "fmt"

// AuthMethodCephX is CEPH_AUTH_CEPHX
// (ceph/ceph/blob/v20.2.4/src/include/ceph_fs.h), the authentication method
// of a msgr2 AUTH_REQUEST and of an MAuth protocol field.
const AuthMethodCephX uint32 = 2

// AuthenticationError is an explicit server rejection of authentication or
// renewal: AUTH_BAD_METHOD, or a nonzero CephX reply status. It preserves the
// method and the server's result code for errors.As; Code is the wire result,
// not a host OS errno. Local cryptographic failures are separate errors. It
// may also be the cause of an OutcomeUnknownError for a started command.
type AuthenticationError struct {
	Method uint32
	Code   int32
	// AllowedMethods and AllowedModes carry the peer's raw method and
	// connection mode lists on AUTH_BAD_METHOD. Treat them as read-only.
	AllowedMethods, AllowedModes []uint32
}

func (e *AuthenticationError) Error() string {
	return fmt.Sprintf("ceph: authentication method %d rejected with code %d", e.Method, e.Code)
}
