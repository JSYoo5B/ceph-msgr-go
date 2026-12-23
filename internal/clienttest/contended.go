package clienttest

import (
	"context"
	"sync"
	"testing"
	"time"
)

// sampledContext reports, by closing sampled, the first Err call that saw a
// live context, so a test can cancel only after a wait has sampled ctx.
type sampledContext struct {
	context.Context
	once    sync.Once
	sampled chan struct{}
}

func newSampledContext() (*sampledContext, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	return &sampledContext{Context: ctx, sampled: make(chan struct{})}, cancel
}

func (c *sampledContext) Err() error {
	err := c.Context.Err()
	if err == nil {
		c.once.Do(func() { close(c.sampled) })
	}
	return err
}

// ContendedCancel holds mu while call samples a live ctx, then cancels ctx,
// publishes under mu and releases it. It returns the call's error.
func ContendedCancel(t *testing.T, mu sync.Locker, call func(context.Context) error, publish func()) error {
	t.Helper()
	ctx, cancel := newSampledContext()
	defer cancel()
	mu.Lock()
	done := make(chan error, 1)
	go func() { done <- call(ctx) }()
	select {
	case <-ctx.sampled:
	case <-time.After(5 * time.Second):
		cancel()
		mu.Unlock()
		t.Fatal("contended call did not sample a live context")
	}
	cancel()
	publish()
	mu.Unlock()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("contended call did not return after cancellation")
		return nil
	}
}
