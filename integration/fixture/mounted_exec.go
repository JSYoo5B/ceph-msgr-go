package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strconv"

	"github.com/testcontainers/testcontainers-go"
	containerexec "github.com/testcontainers/testcontainers-go/exec"
)

// mountedExec snapshots output even when Exec discards its stream on
// cancellation. Each invocation owns a distinct file because a canceled
// process may still write until the fixture terminates its container.
func mountedExec(ctx context.Context, target testcontainers.Container, dir, mount string, args []string, w io.Writer, limit int64, opts ...containerexec.ProcessOption) (code int, err error) {
	file, err := os.CreateTemp(dir, ".fixture-output-*")
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, file.Close(), os.Remove(file.Name())) }()
	script := `exec >"$0" 2>&1; exec "$@"`
	if limit > 0 {
		// Drain the rest so exceeding the encoder log bound cannot SIGPIPE
		// the builder or mask its own exit status.
		// Use unbuffered writes so a short error is visible before EOF.
		script = `set -o pipefail
n=$1
shift
"$@" 2>&1 | python3 -u -c '
import os, sys
remaining = int(sys.argv[1])
while True:
    data = os.read(0, 65536)
    if not data:
        break
    if remaining:
        remaining -= sys.stdout.buffer.write(data[:remaining])
' "$n" >"$0"`
		args = append([]string{strconv.FormatInt(limit+1, 10)}, args...)
	}
	command := append([]string{"bash", "-ec", script, path.Join(mount, filepath.Base(file.Name()))}, args...)
	code, stream, err := target.Exec(ctx, command, append(opts, containerexec.Multiplexed())...)
	info, statErr := file.Stat()
	err = errors.Join(err, statErr)
	if statErr == nil {
		size := info.Size()
		if limit > 0 && size > limit {
			size = limit
			err = errors.Join(err, fmt.Errorf("container output exceeds %d bytes", limit))
		}
		_, copyErr := io.CopyN(w, file, size)
		err = errors.Join(err, copyErr)
	}
	// The shell itself can fail before redirecting the command.
	if stream != nil {
		_, copyErr := io.Copy(w, stream)
		err = errors.Join(err, copyErr)
	}
	return code, err
}
