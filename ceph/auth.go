package ceph

import "fmt"

// AuthenticationError is an explicit server rejection of authentication or
// renewal: AUTH_BAD_METHOD, or a nonzero CephX reply status. It preserves the
// method and the server's result code for errors.As; Code is the wire result,
// not a host OS errno. Local cryptographic failures are separate errors. It
// may also be the cause of an OutcomeUnknownError for a started command.
type AuthenticationError struct {
	Method uint32
	Code   int32
}

func (e *AuthenticationError) Error() string {
	return fmt.Sprintf("ceph: authentication method %d rejected with code %d", e.Method, e.Code)
}
