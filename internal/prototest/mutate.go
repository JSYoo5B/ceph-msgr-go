package prototest

import "github.com/JSYoo5B/ceph-msgr-go/message"

// WithFront is m with its front segment replaced.
func WithFront(m message.Message, front []byte) message.Message { m.Front = front; return m }

// WithHeader is m with its header version and compat replaced.
func WithHeader(m message.Message, version, compat uint16) message.Message {
	m.Version, m.CompatVersion = version, compat
	return m
}
