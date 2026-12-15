package mgrservice_test

import (
	"context"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mgrservice"
)

// Set EnableMgrService before Dial. An ordinary command connection alone
// leaves Open disabled. This example needs a cluster and is compiled, not run.
func ExampleOpen() {
	var options control.Options // Supply the MON addresses, client identity and key.
	options.EnableMgrService = true
	setup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := control.Dial(setup, options)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = client.Close() }()

	service, err := mgrservice.Open(setup, client, mgrservice.Options{
		Service: "example", Daemon: "one",
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	cancel() // The registration survives its setup context.

	// When finished, give the MGR a fresh deadline to acknowledge removal.
	cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	if err := service.Close(cleanup); err != nil {
		fmt.Println("removal unconfirmed:", err)
	}
}
