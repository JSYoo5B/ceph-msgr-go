package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func unansweredOSDRead(err error) bool {
	var unknown *messenger.OutcomeUnknownError
	var server *osd.Error
	return !errors.As(err, &server) && errors.As(err, &unknown) && errors.Is(unknown, context.DeadlineExceeded)
}

func TestUnansweredOSDRead(t *testing.T) {
	for _, err := range []error{nil, &osd.Error{Code: -5}, context.DeadlineExceeded, io.EOF, &messenger.OutcomeUnknownError{Cause: io.EOF}, &messenger.OutcomeUnknownError{Cause: context.Canceled}} {
		if unansweredOSDRead(err) {
			t.Errorf("accepted %v as an unanswered read", err)
		}
	}
	if !unansweredOSDRead(&messenger.OutcomeUnknownError{Cause: context.DeadlineExceeded}) {
		t.Fatal("rejected an uncertain timeout")
	}
}

// Ask the daemon serving the request, since MON acceptance alone does
// not establish which value the OSD is using.
func waitOSDSetting(t *testing.T, ctx context.Context, o *osd.Connection, name, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	query, _ := json.Marshal(map[string]string{"prefix": "config get", "var": name, "format": "json"})
	err := pollOSDSetting(ctx, name, want, func() (osd.CommandResult, error) {
		return o.Command(ctx, ceph.Command{JSON: query})
	}, 500*time.Millisecond)
	if err != nil {
		t.Fatal("waiting for effective OSD setting", name, err)
	}
}

func pollOSDSetting(ctx context.Context, name, want string, get func() (osd.CommandResult, error), interval time.Duration) error {
	for {
		r, err := get()
		if err != nil {
			return err
		}
		if r.Code != 0 {
			return fmt.Errorf("config get code %d: %s", r.Code, r.Message)
		}
		var values map[string]string
		if err := json.Unmarshal(r.Data, &values); err != nil {
			return err
		}
		got, ok := values[name]
		if !ok {
			return fmt.Errorf("config get omitted %s", name)
		}
		if got == want {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("got %q, want %q: %w", got, want, ctx.Err())
		case <-time.After(interval):
		}
	}
}

func TestPollOSDSetting(t *testing.T) {
	calls := 0
	err := pollOSDSetting(t.Context(), "setting", "10", func() (osd.CommandResult, error) {
		calls++
		if calls > 2 {
			t.Fatal("extra poll")
		}
		data := []string{`{"setting":"11"}`, `{"setting":"10"}`}[calls-1]
		return osd.CommandResult{Result: ceph.Result{Data: []byte(data)}}, nil
	}, 0)
	if err != nil || calls != 2 {
		t.Fatal("delayed setting", calls, err)
	}
	for _, result := range []ceph.Result{{Code: -5, Data: []byte(`{"setting":"10"}`)}, {Data: []byte(`{}`)}, {Data: []byte(`invalid`)}, {Data: []byte(`{"setting":"11"}`)}} {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := pollOSDSetting(ctx, "setting", "10", func() (osd.CommandResult, error) { return osd.CommandResult{Result: result}, nil }, time.Hour); err == nil {
			t.Errorf("accepted %+v", result)
		}
	}
}
