package osd_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// A short deadline on WatchMaps would stop subscription recovery too.
// Put it on Next to keep the stream available for a second wait.
// This example needs a cluster and is compiled, not run.
func ExampleWatchMaps() {
	var options control.Options // Supply the MON addresses, client identity and key.
	setup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	client, err := control.Dial(setup, options)
	cancel()
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = client.Close() }()

	lifetime, stop := context.WithTimeout(context.Background(), time.Minute)
	defer stop()
	stream, err := osd.WatchMaps(lifetime, client, osd.MapOptions{})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = stream.Close() }()

	wait, endWait := context.WithTimeout(lifetime, time.Second)
	batch, err := stream.Next(wait)
	endWait()
	if errors.Is(err, context.DeadlineExceeded) && lifetime.Err() == nil {
		batch, err = stream.Next(lifetime)
	}
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("full maps received:", len(batch.FullMaps))
}

// Canceling registration or closing local delivery after WATCH succeeds
// leaves the remote watch in place. Use Unwatch to confirm its removal.
// This example needs a cluster and is compiled, not run.
func ExampleConnection_WatchObject() {
	var options control.Options // Supply the MON addresses, client identity and key.
	options.EnableOSD = true
	// Supply the primary, object with raw hash and map epoch from one
	// stable placement. Leave Operations empty for WatchObject.
	var target osd.Target
	var request osd.Request

	setup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := control.Dial(setup, options)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = client.Close() }()
	conn, err := osd.Open(setup, client, target)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = conn.Close() }()

	watch, _, err := conn.WatchObject(setup, request, osd.WatchOptions{})
	cancel()
	if watch == nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = watch.Close() }() // Local cleanup even if removal is uncertain.
	var unknown *messenger.OutcomeUnknownError
	if err != nil && !errors.As(err, &unknown) {
		fmt.Println(err)
		return
	}
	// Even an uncertain registration retains its cookie for cleanup.
	fmt.Println("removing watch", watch.Cookie())
	cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	if _, err := watch.Unwatch(cleanup, request.MapEpoch); err != nil {
		fmt.Println("removal unconfirmed:", err)
		return
	}
	fmt.Println("watch removed")
}
