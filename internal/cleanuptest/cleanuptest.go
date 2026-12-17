// Package cleanuptest provides best-effort teardown for tests and their peers.
// Tests of shutdown must check errors directly.
package cleanuptest

import "io"

// Close releases a handle whose terminal result is outside the assertion.
// Pass the handle directly so defer captures the original receiver even if a
// test reconnects and reassigns it. Check Close directly when testing shutdown.
func Close(c io.Closer) { _ = c.Close() }
