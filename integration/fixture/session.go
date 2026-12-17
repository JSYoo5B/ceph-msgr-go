package main

import (
	"fmt"
	"io"

	"github.com/testcontainers/testcontainers-go"
)

// sessionMarkerPrefix starts the line that announces the Testcontainers
// session of this runner process. Every container, network and volume the
// fixture and the provider create carries that session as
// org.testcontainers.sessionId, and the trusted cleanup inventory of the
// native workflow (tools/native_inventory.py, SESSION_MARKER) reads the line
// from the job log to know which of the engine's resources the job owns.
// The session is derived from the announcing process's parent, so each
// process that creates resources announces its own: the runner (the main helpers),
// the native cache probe, and a routed RGW checkpoint's go test child
// (rgwNativeStartFixture), whose session is not the runner's.
// The announcement only names the job's session: a resource created during
// the job with a session no line announced makes that record inconclusive,
// so a missing or wrong line can never make it verified.
const sessionMarkerPrefix = "Testcontainers session: "

// announceSession writes the marker line before the runner creates any
// Docker resource.
func announceSession(w io.Writer) {
	_, _ = fmt.Fprintf(w, "%s%s\n", sessionMarkerPrefix, testcontainers.SessionID())
}
