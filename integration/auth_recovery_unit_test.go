package integration_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"syscall"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestAuthenticationRejectionOracle(t *testing.T) {
	rejection := func() error { return &ceph.AuthenticationError{Method: 2, Code: -cephEACCES} }
	resetErr := &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ECONNRESET)}
	for _, test := range []struct {
		name string
		err  error
		want bool
	}{
		{"explicit", rejection(), true},
		{"wrapped", fmt.Errorf("authentication: %w", rejection()), true},
		{"inflight endpoint rejection", &messenger.OutcomeUnknownError{Cause: errors.Join(rejection(), rejection(), rejection())}, true},
		{"nested inflight endpoint rejection", fmt.Errorf("MON read: %w", &messenger.OutcomeUnknownError{Cause: errors.Join(fmt.Errorf("first endpoint: %w", rejection()), fmt.Errorf("next endpoint: %w", rejection()))}), true},
		{"endpoint EOF and explicit rejection", errors.Join(io.EOF, rejection()), true},
		{"endpoint deadline and explicit rejection", errors.Join(context.DeadlineExceeded, rejection()), true},
		{"nested inflight auth and transport", fmt.Errorf("MON read: %w", &messenger.OutcomeUnknownError{Cause: errors.Join(fmt.Errorf("first endpoint: %w", rejection()), errors.Join(io.EOF, resetErr, context.DeadlineExceeded))}), true},
		{"nil", nil, false},
		{"no auth rejection", io.EOF, false},
		{"transport only", errors.Join(io.EOF, resetErr, context.DeadlineExceeded), false},
		{"missing cause", &messenger.OutcomeUnknownError{}, false},
		{"different code", errors.Join(rejection(), &ceph.AuthenticationError{Method: 2, Code: -cephEPERM}), false},
		{"different method", errors.Join(rejection(), &ceph.AuthenticationError{Method: 1, Code: -cephEACCES}), false},
		{"joined protocol failure", &messenger.OutcomeUnknownError{Cause: errors.Join(rejection(), message.ErrFrame)}, false},
		{"joined crypto failure", &messenger.OutcomeUnknownError{Cause: errors.Join(rejection(), transport.ErrAuthentication)}, false},
		{"joined unknown failure", &messenger.OutcomeUnknownError{Cause: errors.Join(rejection(), errors.New("unrecognized failure"))}, false},
		{"transport cannot mask protocol", errors.Join(rejection(), resetErr, message.ErrFrame), false},
		{"net operation wraps unknown", errors.Join(rejection(), &net.OpError{Err: errors.New("unrecognized failure")}), false},
		{"net operation wraps crypto", errors.Join(rejection(), &net.OpError{Err: transport.ErrAuthentication}), false},
		{"net error spoof", errors.Join(rejection(), authOracleNetError{}), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := matchesAuthenticationRejection(test.err, 2, -13); got != test.want {
				t.Fatalf("incorrect authentication rejection classification: got=%t want=%t error=%q", got, test.want, fmt.Sprint(test.err))
			}
		})
	}
}
