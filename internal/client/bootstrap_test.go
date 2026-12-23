package client

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"
)

func TestBootstrapRetryAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, result := range []error{nil, io.ErrUnexpectedEOF} {
			attempts := 0
			err := bootstrap(t.Context(), time.Second, func(ctx context.Context) error {
				attempts++
				if attempts == 1 {
					return io.EOF
				}
				<-ctx.Done()
				return result
			})
			if attempts != 2 {
				t.Fatalf("got %d attempts, want one retry", attempts)
			}
			if result == nil && err != nil {
				t.Fatal("lost successful retry", err)
			}
			if result != nil && (!errors.Is(err, result) || !errors.Is(err, context.DeadlineExceeded)) {
				t.Fatal("lost retry error or deadline", err)
			}
		}
	})
}
