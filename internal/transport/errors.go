package transport

// connectionError is a frame-layer sentinel whose public kind is declared in
// messenger, which this package cannot import. Error is the sentinel's own
// message; Unwrap is the public kind once messenger has installed it.
type connectionError struct {
	msg  string
	kind error
}

func (e *connectionError) Error() string { return e.msg }
func (e *connectionError) Unwrap() error { return e.kind }

// ErrorKinds are the public messenger sentinels the frame-layer sentinels
// match with errors.Is.
type ErrorKinds struct {
	CRC         error // matched by ErrCRC
	Aborted     error // matched by ErrAborted
	Nonce       error // matched by ErrNonce
	Compression error // matched by ErrCompression
}

// InstallErrorKinds makes each frame-layer sentinel wrap its public kind.
// messenger calls it once from its package initialization, before any
// connection exists; it is not safe to call concurrently with error use.
func InstallErrorKinds(k ErrorKinds) {
	ErrCRC.(*connectionError).kind = k.CRC
	ErrAborted.(*connectionError).kind = k.Aborted
	ErrNonce.(*connectionError).kind = k.Nonce
	ErrCompression.(*connectionError).kind = k.Compression
}
