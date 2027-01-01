package mgr

import (
	"context"
	"errors"
	"fmt"

	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	mgrproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
)

// ErrMonitorExpired refuses a send through a MonitorSession whose MON
// session has ended. It wraps messenger.ErrNotSent and the session's cause.
var ErrMonitorExpired = errors.New("ceph: MGR daemon MON session handle expired")

// MonReport is the consumer's content of one report. ServiceMap is an
// encoded ServiceMap or empty: the MON keeps its current ServiceMap for an
// empty one, and a nonempty one replaces it whatever its epoch. Digest is
// one encoded PGMapDigest and is required.
// Supply health checks and progress events in the form expected by
// the MON. The library adds the daemon's global ID and validates the
// encoded PGMapDigest (Tentacle structure 5/1) before transmission.
type MonReport struct {
	HealthChecks   []cephmgr.HealthCheck
	ServiceMap     []byte
	ProgressEvents []cephmgr.ProgressEvent
	Digest         []byte
}

// MonitorSession binds reports to the MON session admitted when Monitor
// returned. The handle expires on disconnect, Close or daemon failure.
// Obtain another handle after reconnection. Reports are never replayed.
//
// SendReport returns nil after a local socket write. The MON sends no
// reply and silently drops reports from a GID other than the active
// manager. Check the committed digest with control.Client.Statfs and
// committed health checks with a MON query.
//
// A refusal before writing wraps messenger.ErrNotSent and its cause,
// including ErrMonitorExpired for an expired handle. Session termination
// withdraws queued reports under the daemon lock. A write that starts
// and then fails or is abandoned returns a messenger.OutcomeUnknownError.
//
// Report handling follows Ceph v20.2.4 src/mgr/DaemonServer.cc send_report
// and src/mon/MgrStatMonitor.cc preprocess_report.
type MonitorSession struct {
	daemon *Daemon
	// monitor binds the handle to the admitted MON session.
	monitor *daemoncore.MonitorSession[ControlMessage]
}

// Monitor waits under ctx for an admitted MON session and returns a handle
// bound to it. ctx bounds only this wait; a daemon that closed or failed
// returns its terminal cause.
func (d *Daemon) Monitor(ctx context.Context) (*MonitorSession, error) {
	monitor, err := daemoncore.OpenMonitor[ControlMessage](ctx, d.core, expired)
	if err != nil {
		return nil, err
	}
	return &MonitorSession{daemon: d, monitor: monitor}, nil
}

// Generation is the local MON session number, counting failed admissions, as
// State.Monitor.Generation and MapEvent.MonitorGeneration.
func (m *MonitorSession) Generation() uint64 { return m.monitor.Generation() }

// Endpoint is the MON session's peer address.
func (m *MonitorSession) Endpoint() string { return m.monitor.Endpoint() }

// Done is closed once the MON session has ended; the handle has expired by
// then.
func (m *MonitorSession) Done() <-chan struct{} { return m.monitor.Done() }

func expired(cause error) error {
	return fmt.Errorf("%w: %w", ErrMonitorExpired, daemon.NotSent(cause))
}

// SendReport sends one MMonMgrReport with this daemon's global ID on the
// handle's MON session. The content is checked and encoded before anything
// else (cephmgr.ErrMgrReportContent, or messenger.ErrLimitExceeded when the frame exceeds
// MaxFrameSize, which is decided from the content's lengths before any of
// it is copied). Then, under the daemon lock, a handle whose session has
// ended is refused with ErrMonitorExpired and a ctx that has ended with
// an error wrapping messenger.ErrNotSent. Otherwise the report waits for the session's
// ordered writer; see the outcomes on MonitorSession. Nothing is retried,
// and a report is never sent on another session.
func (m *MonitorSession) SendReport(ctx context.Context, report MonReport) error {
	d := m.daemon
	// The caller's slices are shared, not copied: the encoder bounds the
	// whole frame first and sorts only its own copies.
	content := cephmgr.MonMgrReport{HealthChecks: report.HealthChecks, ServiceMap: report.ServiceMap, Progress: report.ProgressEvents, Digest: report.Digest}
	content.GlobalID = d.core.Identity().GlobalID
	return daemoncore.SendMonitor(ctx, m.monitor, content, mgrproto.EncodeMonMgrReport)
}
