package main

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Keep a successful read when a later read fails, and the last failure
// when a later read succeeds without meeting the condition.
type pollEvidence struct{ observation, query error }

func (p *pollEvidence) record(value any, err error) {
	if err != nil {
		if p.query == nil || (!errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled)) {
			p.query = err
		}
	} else {
		p.observation = fmt.Errorf("last observation: %.1024s", fmt.Sprintf("%+v", value))
	}
}
func (p pollEvidence) failure(cause error) error { return errors.Join(cause, p.query, p.observation) }

// Only a read-only check may request another sample. An error from check
// itself is terminal, including an invalid transition.
func pollUntil(ctx context.Context, interval time.Duration, what string, check func(*pollEvidence) (bool, error)) error {
	var last pollEvidence
	for {
		done, err := check(&last)
		if err != nil {
			return fmt.Errorf("%s: %w", what, last.failure(err))
		}
		if done {
			return nil
		}
		if err := sleepContext(ctx, interval); err != nil {
			return fmt.Errorf("%s: %w", what, last.failure(err))
		}
	}
}

func sleepContext(ctx context.Context, delay time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// sampleWindow calls sample on a schedule of one call per every from its
// start, the duration of a call not added to the interval, and once more when
// window has elapsed. It goes on until a sample begun at or after the end of
// window has returned and minimum samples were taken: a status query that
// takes seconds while a fault holds thins the schedule (one cut window once
// took 3 samples in 32.6 s), and a sample past its scheduled start follows at
// once. It returns the seconds from the
// first sample's start to the last sample's end.
func sampleWindow(ctx context.Context, window, every time.Duration, minimum int, sample func() error) (float64, error) {
	if window <= 0 || every <= 0 || minimum < 1 {
		return 0, errors.New("invalid sampling window")
	}
	started := time.Now()
	for taken := 1; ; taken++ {
		begun := time.Since(started)
		if err := sample(); err != nil {
			return 0, err
		}
		elapsed := time.Since(started)
		// Only a sample begun once window has elapsed observes the end of
		// the window: one that straddles it began inside the window.
		if begun >= window && taken >= minimum {
			return elapsed.Seconds(), nil
		}
		next := time.Duration(taken)*every - elapsed
		if begun < window {
			next = min(next, window-elapsed)
		}
		if next > 0 {
			if err := sleepContext(ctx, next); err != nil {
				return 0, err
			}
		} else if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
}
