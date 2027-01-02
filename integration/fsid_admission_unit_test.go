package integration_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"syscall"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

func TestFSIDMismatchCounter(t *testing.T) {
	refusal := func() error { return ceph.ErrFSIDMismatch }
	if !fsidRefusedByEverySeed(errors.Join(refusal(), fmt.Errorf("seed 2: %w", refusal()), refusal()), 3) {
		t.Fatal("one wrapped refusal per seed was not accepted")
	}
	for name, err := range map[string]error{
		"one refusal and two transport failures": errors.Join(refusal(), io.EOF, syscall.ECONNREFUSED),
		"a refusal beside a timeout":             errors.Join(refusal(), refusal(), context.DeadlineExceeded),
		"a missing seed":                         errors.Join(refusal(), refusal()),
		"a repeated refusal":                     errors.Join(refusal(), refusal(), refusal(), refusal()),
		"an authentication rejection":            errors.Join(refusal(), refusal(), &ceph.AuthenticationError{Method: 2, Code: -cephEACCES}),
		"same text without the sentinel":         errors.Join(refusal(), refusal(), errors.New(ceph.ErrFSIDMismatch.Error())),
		"no error":                               nil,
	} {
		if fsidRefusedByEverySeed(err, 3) {
			t.Errorf("%s was accepted as three FSID refusals", name)
		}
	}
}
