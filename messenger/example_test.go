package messenger_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// A timeout can match both a local deadline and an uncertain operation.
// Check the shared Messenger outcome first so a timeout handler cannot
// accidentally repeat a mutation that reached the daemon.
func ExampleOutcomeUnknownError() {
	err := fmt.Errorf("write object: %w", &messenger.OutcomeUnknownError{Cause: context.DeadlineExceeded})
	var unknown *messenger.OutcomeUnknownError
	switch {
	case errors.As(err, &unknown):
		fmt.Println("verify object state before deciding to retry")
	case errors.Is(err, messenger.ErrNotSent):
		fmt.Println("transmission never started")
	default:
		fmt.Println(err)
	}
	fmt.Println("deadline exceeded:", errors.Is(err, context.DeadlineExceeded))
	// Output:
	// verify object state before deciding to retry
	// deadline exceeded: true
}
