package control_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// A dialed client lives until Close; the Dial context bounds only setup and
// each command context bounds only its own wait. This example needs a
// reachable cluster, so it is compiled but not run.
func ExampleClient_MonCommand() {
	key, err := ceph.ParseKey(os.Getenv("CEPH_CLIENT_KEY"))
	if err != nil {
		fmt.Println(err)
		return
	}
	setup, cancelSetup := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelSetup()
	client, err := control.Dial(setup, control.Options{
		Monitors: []string{"192.0.2.10:3300"},
		Identity: "client.admin",
		Key:      key,
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = client.Close() }()

	call, cancelCall := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCall()
	result, err := client.MonCommand(call, ceph.Command{JSON: []byte(`{"prefix":"osd pool create","pool":"example"}`)})

	var unknown *messenger.OutcomeUnknownError
	var rejected *ceph.CommandError
	switch {
	case err == nil:
		fmt.Println("applied", result.Code)
	case errors.As(err, &unknown):
		// Verify with a read instead of resending the creation.
		verify, cancelVerify := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelVerify()
		pools, err := client.MonCommand(verify, ceph.Command{JSON: []byte(`{"prefix":"osd pool ls","format":"json"}`)})
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Printf("pools: %s\n", pools.Data)
	case errors.As(err, &rejected):
		fmt.Println("daemon rejected creation", rejected.Code, rejected.Message)
	default:
		fmt.Println("creation failed", err)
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
		if errors.Is(err, context.DeadlineExceeded) {
			continue // Only this wait ended. The watch is still active.
		}
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println("settings:", len(config))
	}
}
