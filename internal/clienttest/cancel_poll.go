package clienttest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// CancelBeforePublish holds the queue lock across a live Err sample,
// cancellation and publication. The next live wait must get the item.
func CancelBeforePublish[T any](t *testing.T, mu *sync.Mutex, next func(context.Context) (T, error), publish func()) T {
	t.Helper()
	err := ContendedCancel(t, mu, func(ctx context.Context) error { _, err := next(ctx); return err }, publish)
	if !errors.Is(err, context.Canceled) {
		t.Fatal("canceled wait", err)
	}
	bound, release := context.WithTimeout(t.Context(), 5*time.Second)
	defer release()
	got, err := next(bound)
	if err != nil {
		t.Fatal("live wait", err)
	}
	return got
}
