package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestPollRetainsBothObservationsAndFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		sentinel := errors.New("map query failed")
		calls := 0
		err := pollUntil(ctx, time.Second, "waiting for epoch", func(last *pollEvidence) (bool, error) {
			calls++
			if calls == 2 {
				last.record(nil, sentinel)
			} else {
				last.record("epoch=42", nil)
			}
			return false, nil
		})
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, sentinel) || !strings.Contains(err.Error(), "epoch=42") {
			t.Fatal(err)
		}
		calls = 0
		err = pollUntil(t.Context(), time.Second, "terminal", func(*pollEvidence) (bool, error) { calls++; return false, sentinel })
		if !errors.Is(err, sentinel) || calls != 1 {
			t.Fatal(err, calls)
		}
	})
}

func TestCephCommandDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := boundedCeph(func(ctx context.Context, _ ...string) ([]byte, error) {
			<-ctx.Done()
			return []byte("partial"), ctx.Err()
		})
		raw, err := run(t.Context(), "auth", "private-argument")
		if string(raw) != "partial" || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "ceph auth") || strings.Contains(err.Error(), "private-argument") {
			t.Fatal(string(raw), err)
		}
	})
}
