package control

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestClosedClientRejectsCommandsBeforeValidation(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	options.MaxFrameSize = 4096
	c, err := Dial(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	for _, call := range []func(context.Context, ceph.Command) (ceph.Result, error){c.MonCommand, c.MgrCommand} {
		for _, command := range []ceph.Command{
			{JSON: []byte(`{"prefix":"status"}`)},
			{JSON: []byte(`not JSON`)},
			{JSON: []byte(`{"prefix":"status"}`), Input: make([]byte, c.options.MaxFrameSize)},
		} {
			// A ready admission slot and canceled client lifetime must not
			// randomly select validation errors instead of the close result.
			for i := 0; i < 16; i++ {
				_, err := call(context.Background(), command)
				var unknown *messenger.OutcomeUnknownError
				if !errors.Is(err, messenger.ErrClosed) || errors.As(err, &unknown) {
					t.Fatal("command on closed client lost its known shutdown result", err)
				}
			}
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := call(ctx, ceph.Command{}); !errors.Is(err, context.Canceled) {
			t.Fatal("already canceled operation lost its context result", err)
		}
	}
}
