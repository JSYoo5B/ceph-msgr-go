package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
)

// containerLogOpener opens the complete Docker log stream of one container,
// such as testcontainers.Container.Logs or a provider daemon handle's Logs.
type containerLogOpener func(context.Context) (io.ReadCloser, error)

// errContainerLogExceedsBound reports a log that did not fit its bound. A
// truncated log is never returned as complete evidence.
var errContainerLogExceedsBound = errors.New("container log exceeds its bound")

// withContainerLog is the only collection path for daemon logs that consumer
// attribution reads whole: every process the container has logged, across
// its runs and respawns, in raw bytes. Its readers number those processes
// (mgr-auth-log, mgr-handshake-log, mgr-vip), count lines over the
// container's whole history (mgr-report-mon-log, osd-role logs), keep its
// last matching lines (mds-role-peer) or keep a time window that a respawn
// can split (service-map lifecycle).
// diagnostics.CollectProcessLog covers only the latest process of the
// container's current run (it streams since the run's start and restarts its
// window at each process start or respawn line) and returns redacted lines;
// diagnostics.Collect keeps a bounded tail. Neither covers these readers, so
// collection stays here: one full Docker log stream, closed when ctx ends,
// with interpretation and bounds owned by read. The latest-process MGR
// refusal read uses diagnostics.CollectManagerRefusals (nativeManagerRefusal)
// and comes here only for the MON windows that it truncates.
//
// A read error stays: read gets it again from every later read, so an
// exact-count read that dropped it cannot turn it into a clean end.
func withContainerLog(ctx context.Context, open containerLogOpener, read func(io.Reader) error) (err error) {
	logs, err := open(ctx)
	if err != nil {
		return err
	}
	closeLog := sync.OnceValue(logs.Close)
	stop := context.AfterFunc(ctx, func() { _ = closeLog() })
	readErr := read(&stickyErrorReader{r: logs})
	stop()
	return errors.Join(readErr, ctx.Err(), closeLog())
}

// stickyErrorReader returns the first error of r, io.EOF included, from every
// later read. io.ReadFull and io.CopyN drop an error that comes with the last
// bytes they need, and an io.Reader need not repeat it.
type stickyErrorReader struct {
	r   io.Reader
	err error
}

func (s *stickyErrorReader) Read(p []byte) (n int, err error) {
	if s.err == nil {
		n, s.err = s.r.Read(p)
	}
	return n, s.err
}

// scanContainerLog lets a streaming reader consume up to limit bytes.
// Probe one more byte so an exact fit is distinguishable from a prefix.
func scanContainerLog(ctx context.Context, open containerLogOpener, limit int64, scan func(io.Reader) error) error {
	return withContainerLog(ctx, open, func(r io.Reader) error {
		bounded := &io.LimitedReader{R: r, N: limit}
		err := scan(bounded)
		if bounded.N == 0 {
			n, probeErr := io.CopyN(io.Discard, r, 1)
			if n != 0 {
				return errors.Join(err, errContainerLogExceedsBound)
			}
			if !errors.Is(probeErr, io.EOF) {
				return errors.Join(err, probeErr)
			}
		}
		return err
	})
}

// dockerLogLineBytes bounds the start of a line that scanDockerLogLines
// passes on.
const dockerLogLineBytes = 64 << 10

// scanDockerLogLines passes each line of a multiplexed Docker log to visit,
// without its newline. It joins the frames of stdout and of stderr
// separately. Of a longer line it passes the first dockerLogLineBytes with
// cut set, and reads and drops the rest. Any read error, and an end inside a
// frame, fails the scan; stdcopy.StdCopy accepts the latter as a complete
// log. r must repeat its error, as the reader of withContainerLog does. visit
// must not retain line.
func scanDockerLogLines(r io.Reader, visit func(line []byte, cut bool) error) error {
	var streams [2]dockerLogLine
	var header [8]byte
	for {
		if _, err := io.ReadFull(r, header[:]); err == io.EOF {
			break
		} else if err != nil {
			return err
		}
		if header[0] != 1 && header[0] != 2 {
			return fmt.Errorf("unexpected Docker log stream %d", header[0])
		}
		line := &streams[header[0]-1]
		line.visit = visit
		if _, err := io.CopyN(line, r, int64(binary.BigEndian.Uint32(header[4:]))); err == io.EOF {
			return io.ErrUnexpectedEOF
		} else if err != nil {
			return err
		}
	}
	// The last line of a stream may have no newline.
	for i := range streams {
		if len(streams[i].start) != 0 {
			if err := streams[i].end(); err != nil {
				return err
			}
		}
	}
	return nil
}

// dockerLogLine collects one stream's current line for scanDockerLogLines.
type dockerLogLine struct {
	start []byte
	cut   bool
	visit func([]byte, bool) error
}

func (l *dockerLogLine) Write(data []byte) (int, error) {
	n := len(data)
	for {
		part, rest, ended := bytes.Cut(data, []byte("\n"))
		if room := dockerLogLineBytes - len(l.start); len(part) > room {
			part, l.cut = part[:room], true
		}
		l.start = append(l.start, part...)
		if !ended {
			return n, nil
		}
		if err := l.end(); err != nil {
			return 0, err
		}
		data = rest
	}
}

func (l *dockerLogLine) end() error {
	err := l.visit(l.start, l.cut)
	l.start, l.cut = l.start[:0], false
	return err
}

// readCompleteContainerLog returns the whole log stream, or
// errContainerLogExceedsBound when it is longer than limit bytes.
func readCompleteContainerLog(ctx context.Context, open containerLogOpener, limit int) ([]byte, error) {
	if limit <= 0 {
		return nil, errors.New("invalid container log bound")
	}
	var data []byte
	err := withContainerLog(ctx, open, func(r io.Reader) error {
		var readErr error
		data, readErr = io.ReadAll(io.LimitReader(r, int64(limit)+1))
		if readErr == nil && len(data) > limit {
			readErr = errContainerLogExceedsBound
		}
		return readErr
	})
	if err != nil {
		return nil, err
	}
	return data, nil
}

// countedReader counts the bytes read through it, so a scan can tell a log
// that exceeded its bound from one that ended within it.
type countedReader struct {
	r io.Reader
	n int64
}

func (c *countedReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// Keep process numbering and event limits with each parser. All three
// readers reject a partial log even when the last line fits the scanner.
type logScanner struct {
	*bufio.Scanner
	counted *countedReader
	limit   int64
}

func newLogScanner(r io.Reader, limit int) *logScanner {
	counted := &countedReader{r: io.LimitReader(r, int64(limit)+1)}
	scanner := bufio.NewScanner(counted)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	return &logScanner{scanner, counted, int64(limit)}
}

func (s *logScanner) Err() error {
	if s.counted.n > s.limit {
		return errContainerLogExceedsBound
	}
	return s.Scanner.Err()
}
