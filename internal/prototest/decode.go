package prototest

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// CheckDecodeFailure checks both envelope refusal and failures after a
// decoder has already read fields. Successful prefixes are allowed.
func CheckDecodeFailure[T any](t *testing.T, name string, typ, version, compat uint16, decode func(message.Message, uint32) (T, error)) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		m := message.Message{Type: typ, Version: version, CompatVersion: compat}
		check := func(limit uint32, cause error) {
			t.Helper()
			got, err := decode(m, limit)
			if cause == nil && err == nil {
				return
			}
			var zero T
			if !reflect.DeepEqual(got, zero) || !errors.Is(err, message.ErrFrame) || !strings.Contains(err.Error(), name) || (cause != nil && !errors.Is(err, cause)) {
				t.Fatalf("front length %d, limit %d: got %+v, %v, want zero and named frame error (cause %v)", len(m.Front), limit, got, err, cause)
			}
		}
		front := make([]byte, 96)
		front[0] = 1
		for i := range front {
			m.Front = front[:i]
			check(4096, nil)
		}
		m.Data = []byte{1}
		check(4096, nil)
		m.Data = nil
		check(uint32(m.FrameSize()-1), wire.ErrLimit)
		m.Type = 0
		check(4096, message.ErrFrame)
	})
}
