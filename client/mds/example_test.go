package mds_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// A bare deadline from RequestCall.WaitSafe leaves the request pending.
// Testing only errors.Is(err, context.DeadlineExceeded) would also match
// a session loss whose cause was a deadline.
func ExampleRequestCall_WaitSafe() {
	for _, err := range []error{
		context.DeadlineExceeded,
		&messenger.OutcomeUnknownError{Cause: context.DeadlineExceeded},
		&mds.RequestForwardedError{DestinationMDS: 2},
	} {
		var unknown *messenger.OutcomeUnknownError
		var forwarded *mds.RequestForwardedError
		switch {
		case errors.As(err, &unknown):
			fmt.Println("reconcile the outcome before another submission")
		case errors.As(err, &forwarded):
			fmt.Println("decide whether to resubmit to rank", forwarded.DestinationMDS)
		case err == context.DeadlineExceeded:
			fmt.Println("wait again on the same RequestCall")
		default:
			fmt.Println(err)
		}
	}
	// Output:
	// wait again on the same RequestCall
	// reconcile the outcome before another submission
	// decide whether to resubmit to rank 2
}
