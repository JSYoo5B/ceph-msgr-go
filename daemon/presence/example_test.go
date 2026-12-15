package presence_test

import (
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
)

// A terminal MON failure ends the entire daemon. Retrying a wait on the
// same daemon cannot recover a map it cannot decode.
func ExampleTerminalError() {
	cause := errors.New("unsupported committed map")
	err := fmt.Errorf("monitor: %w", &presence.TerminalError{Err: cause})
	var terminal *presence.TerminalError
	if errors.As(err, &terminal) {
		fmt.Println("stop the daemon:", terminal.Err)
	}
	// Output:
	// stop the daemon: unsupported committed map
}
