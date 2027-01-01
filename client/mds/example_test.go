package mds_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// A bare deadline from RequestCall.WaitSafe leaves the request pending.
// Testing only errors.Is(err, context.DeadlineExceeded) would also match
// a session loss whose cause was a deadline.
func ExampleRequestCall_WaitSafe() {
	// Supply the client credentials, active rank and request for the cluster.
	var options control.Options
	var target mds.Target
	var request mds.Request
	options.EnableMDS, options.EnableCephFS = true, true
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	owner, err := control.Dial(ctx, options)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = owner.Close() }()
	conn, err := mds.Open(ctx, owner, target)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = conn.Close() }()
	session, err := conn.OpenSession(ctx, mds.SessionOptions{})
	if err != nil {
		fmt.Println(err)
		return
	}
	call, err := session.Submit(ctx, request)
	if err != nil {
		fmt.Println("submission failed", err)
		return
	}
	wait, stop := context.WithTimeout(ctx, time.Second)
	reply, err := call.WaitSafe(wait)
	stop()
	var unknown *messenger.OutcomeUnknownError
	var forwarded *mds.RequestForwardedError
	switch {
	case err == nil:
		fmt.Println("safe reply code", reply.Result)
	case errors.As(err, &unknown):
		fmt.Println("reconcile the outcome before another submission")
	case errors.As(err, &forwarded):
		fmt.Println("decide whether to resubmit to rank", forwarded.DestinationMDS)
	case errors.Is(err, context.DeadlineExceeded):
		// Only the short wait ended. Keep the original transaction.
		reply, err = call.WaitSafe(ctx)
		if err != nil {
			fmt.Println("second wait", err)
			return
		}
		fmt.Println("safe reply code", reply.Result)
	default:
		fmt.Println(err)
	}
}
