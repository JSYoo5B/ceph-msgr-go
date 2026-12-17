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

// MGR daemon reports to MON.
//
// An active native MGR sends its MON an MMonMgrReport every report period
// (ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc, send_report): its health
// checks, an encoded ServiceMap when it changed, its progress events and its
// own GID in the front, and a PGMapDigest in the data segment. Here every
// part is the consumer's: the library encodes what the consumer supplies
// (internal/proto/mgr), adds this daemon's global ID and carries
// it on one MON session. It computes no statistic, aggregates no PGMap,
// keeps no report schedule and resends nothing. The digest is the
// consumer's pre-encoded PGMapDigest in the encoding a Tentacle MGR uses
// (structure 5/1 with CEPH_FEATURES_ALL); the library reads it completely
// before anything is sent and refuses what the MON could not decode, since
// the MON decodes it outside an exception handler.
//
// The MON replies nothing and accepts a report only from the MgrMap's
// active GID (ceph/ceph/blob/v20.2.4/src/mon/MgrStatMonitor.cc,
// preprocess_report): from a standby, or after this daemon lost the active
// role, it drops the report without a trace on the wire. A nil SendReport
// therefore means a local write on that MON session, never MON acceptance;
// what the MON committed is observed through MON reads (control.Client.Statfs
// answers from the committed digest, `health detail` lists the committed
// checks).
//
// Reports go through a MonitorSession, a handle bound to one admitted MON
// session. When that session ends (MON loss and reconnection, a session
// failure, Close or a terminal daemon cause) the handle expires: SendReport
// through it is refused with ErrMonitorExpired before anything is
// queued, and one already waiting to be written is withdrawn under the
// daemon lock that records the end, so nothing is written on that session
// after its end was recorded. The report is never moved to the replacement
// session; the consumer obtains a new handle (Monitor) and decides what to
// send there. Outcomes are those of the other daemon-role sends: nil once
// the frame was written to the socket; an error wrapping messenger.ErrNotSent when it
// never started; a messenger.OutcomeUnknownError when the write started and then
// failed or was abandoned.

// ErrMonitorExpired refuses a send through a MonitorSession whose MON
// session has ended. It wraps messenger.ErrNotSent and the session's cause.
var ErrMonitorExpired = errors.New("ceph: MGR daemon MON session handle expired")

// MonReport is the consumer's content of one report. ServiceMap is an
// encoded ServiceMap or empty: the MON keeps its current ServiceMap for an
// empty one, and a nonempty one replaces it whatever its epoch. Digest is
// one encoded PGMapDigest and is required.
type MonReport struct {
	HealthChecks   []cephmgr.HealthCheck
	ServiceMap     []byte
	ProgressEvents []cephmgr.ProgressEvent
	Digest         []byte
}

// MonitorSession is a handle bound to one admitted MON session of a
// Daemon. Its identity is fixed when Monitor returns it.
type MonitorSession struct {
	daemon *Daemon
	// inbox holds maps and digests shared by handles to this session only.
	inbox *monSession
	// monitor binds the handle to the admitted MON session.
	monitor *daemoncore.MonitorSession[struct{}]
}

// Monitor waits under ctx for an admitted MON session and returns a handle
// bound to it. ctx bounds only this wait; a daemon that closed or failed
// returns its terminal cause.
func (d *Daemon) Monitor(ctx context.Context) (*MonitorSession, error) {
	monitor, err := daemoncore.OpenMonitor[struct{}](ctx, d.core, expired)
	if err != nil {
		return nil, err
	}
	return &MonitorSession{daemon: d, monitor: monitor, inbox: monitor.Delivery.(*monSession)}, nil
}

// Generation is the MON session's local admission count, as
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
	message, err := mgrproto.EncodeMonMgrReport(content, m.monitor.Limit())
	return m.monitor.Send(ctx, message, err)
}
