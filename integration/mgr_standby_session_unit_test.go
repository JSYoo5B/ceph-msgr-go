package integration_test

import (
	"context"
	"io"
	"testing"
)

func TestStandbyDisconnectNeedsLiveControl(t *testing.T) {
	if !standbyControlAlive(nil, nil, io.EOF) || standbyControlAlive(nil, io.EOF, io.EOF) || standbyControlAlive(context.Canceled, nil, io.EOF) || standbyControlAlive(nil, nil, nil) {
		t.Fatal("expected only an isolated session end")
	}
}
