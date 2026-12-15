package control_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// mutationOutcome is the decision a caller makes after a mutating call
// returns. Only a received reply establishes the result. An uncertain outcome
// must be resolved by reading cluster state, never by sending the mutation
// again because a local wait ended.
func mutationOutcome(result ceph.Result, err error) string {
	var unknown *messenger.OutcomeUnknownError
	var rejected *ceph.CommandError
	switch {
	case err == nil:
		return fmt.Sprintf("applied: code %d", result.Code)
	case errors.As(err, &unknown):
		return fmt.Sprintf("unknown (%v): read cluster state before deciding to retry", unknown.Cause)
	case errors.As(err, &rejected):
		return fmt.Sprintf("rejected by the daemon: code %d %q", rejected.Code, rejected.Message)
	default:
		return fmt.Sprintf("failed: %v", err)
	}
}

// A daemon command's context bounds only the local wait. A deadline that
// expires after transmission started reports a messenger.OutcomeUnknownError: the
// daemon may still have applied the mutation, so the caller verifies before
// acting again. (An MDS request wait instead returns the bare context error
// while its call stays pending. See client/mds.RequestCall.)
func ExampleClient_MonCommand() {
	timedOut := &messenger.OutcomeUnknownError{Cause: context.DeadlineExceeded}
	fmt.Println(mutationOutcome(ceph.Result{}, timedOut))
	fmt.Println(errors.Is(timedOut, context.DeadlineExceeded))

	closed := fmt.Errorf("create pool: %w", &messenger.OutcomeUnknownError{Cause: messenger.ErrClosed})
	fmt.Println(mutationOutcome(ceph.Result{}, closed))

	rejected := &ceph.CommandError{Code: -17, Message: "pool 'example' already exists"}
	fmt.Println(mutationOutcome(ceph.Result{Code: -17}, rejected))
	fmt.Println(mutationOutcome(ceph.Result{}, nil))
	// Output:
	// unknown (context deadline exceeded): read cluster state before deciding to retry
	// true
	// unknown (ceph: client closed): read cluster state before deciding to retry
	// rejected by the daemon: code -17 "pool 'example' already exists"
	// applied: code 0
}

// A dialed client lives until Close; the Dial context bounds only setup and
// each command context bounds only its own wait. This example needs a
// reachable cluster, so it is compiled but not run.
func Example() {
	key, err := ceph.ParseKey(os.Getenv("CEPH_CLIENT_KEY"))
	if err != nil {
		log.Fatal(err)
	}
	setup, cancelSetup := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelSetup()
	client, err := control.Dial(setup, control.Options{
		Monitors: []string{"192.0.2.10:3300"},
		Identity: "client.admin",
		Key:      key,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = client.Close() }()

	call, cancelCall := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCall()
	result, err := client.MonCommand(call, ceph.Command{JSON: []byte(`{"prefix":"osd pool create","pool":"example"}`)})
	fmt.Println(mutationOutcome(result, err))
	var unknown *messenger.OutcomeUnknownError
	if errors.As(err, &unknown) {
		// Verify with a read instead of resending the creation.
		verify, cancelVerify := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelVerify()
		pools, err := client.MonCommand(verify, ceph.Command{JSON: []byte(`{"prefix":"osd pool ls","format":"json"}`)})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("pools: %s\n", pools.Data)
	}
}

// Canceling the WatchConfig context on return from a setup helper would
// end the subscription. Let its consumer own that context instead.
// This example needs a cluster and is compiled, not run.
func ExampleClient_WatchConfig() {
	var options control.Options // Supply the MON addresses, client identity and key.
	setup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	client, err := control.Dial(setup, options)
	cancel() // The client's lifetime is independent of setup.
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = client.Close() }()

	lifetime, stop := context.WithCancel(context.Background())
	defer stop()
	stream, err := client.WatchConfig(lifetime, control.ConfigOptions{})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = stream.Close() }()

	for range 2 {
		wait, endWait := context.WithTimeout(lifetime, 5*time.Second)
		config, err := stream.Next(wait)
		endWait()
		if err == context.DeadlineExceeded {
			continue // Only this wait ended. The watch is still active.
		}
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println("settings:", len(config))
	}
}
