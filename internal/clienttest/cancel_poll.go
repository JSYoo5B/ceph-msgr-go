package clienttest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type sampledWait struct {
	context.Context
	once    sync.Once
	sampled chan struct{}
}

func (w *sampledWait) Err() error {
	err := w.Context.Err()
	w.once.Do(func() { close(w.sampled) })
	return err
}

// CancelBeforePublish holds the queue lock across a live Err sample,
// cancellation and publication. The next live wait must get the item.
func CancelBeforePublish[T any](t *testing.T, mu *sync.Mutex, next func(context.Context) (T, error), publish func()) T {
	t.Helper()
	bound, release := context.WithTimeout(t.Context(), 5*time.Second)
	defer release()
	ctx, cancel := context.WithCancel(bound)
	defer cancel()
	wait := &sampledWait{Context: ctx, sampled: make(chan struct{})}
	result := make(chan error, 1)
	mu.Lock()
	go func() { _, err := next(wait); result <- err }()
	select {
	case <-wait.sampled:
	case <-bound.Done():
		mu.Unlock()
		t.Fatal("wait did not sample context")
	}
	cancel()
	publish()
	mu.Unlock()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("canceled wait", err)
		}
	case <-bound.Done():
		t.Fatal("canceled wait did not finish")
	}
	got, err := next(bound)
	if err != nil {
		t.Fatal("live wait", err)
	}
	return got
}
