package main

import (
	"context"
	"errors"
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
// refusal read uses diagnostics.CollectManagerRefusals (nativeManagerRefusal).
func withContainerLog(ctx context.Context, open containerLogOpener, read func(io.Reader) error) (err error) {
	logs, err := open(ctx)
	if err != nil {
		return err
	}
	closeLog := sync.OnceValue(logs.Close)
	stop := context.AfterFunc(ctx, func() { _ = closeLog() })
	readErr := read(logs)
	stop()
	return errors.Join(readErr, ctx.Err(), closeLog())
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
