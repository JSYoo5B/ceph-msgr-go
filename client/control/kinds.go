package control

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// The state below is kept beside the client core as client kinds, never as
// fields of Client: each kind registers the hooks through which the core
// reports MON session, identity and lifetime events, and each is guarded by
// the core lock unless a comment says otherwise. A kind is created by its
// first use, so a client that never opens one registers nothing for it.

// monWatchState holds the FIFO log watch and the full-snapshot watches
// (ConfigStream, DigestStream and ServiceMapStream) of a client.
type monWatchState struct {
	log        *LogStream
	config     *ConfigStream
	digest     *DigestStream
	serviceMap *ServiceMapStream
}

var monWatchKind = client.NewKind[monWatchState]("MON log and snapshot watches")

func (c *Client) monWatches() *monWatchState {
	return monWatchKind.Of(c.core, func() (*monWatchState, client.Hooks) {
		w := &monWatchState{}
		stop := func(err error) func() {
			snapshots := c.stopMonSnapshotsLocked(err)
			log := w.log
			if log != nil {
				log.stopLocked(err)
			}
			return func() {
				for _, watch := range snapshots {
					watch.cancelWatch()
				}
				if log != nil {
					log.cancel()
				}
			}
		}
		return w, client.Hooks{
			MonTypes: []uint16{ceph.MgrDigestMessage, ceph.ServiceMapMessage, ceph.ConfigMessage, ceph.LogMessage},
			HandleMon: func(source *messenger.Session, m message.Message) error {
				switch m.Type {
				case ceph.MgrDigestMessage:
					return c.handleDigest(source, m)
				case ceph.ServiceMapMessage:
					return c.handleServiceMap(source, m)
				case ceph.ConfigMessage:
					return c.handleConfig(source, m)
				default:
					return c.handleLog(source, m)
				}
			},
			SourceFailed: func(source *messenger.Session, err error) {
				c.stopLogForFailedSession(source, err)
				c.stopMonSnapshotsForFailedSession(source, err)
			},
			SettleSources: func() {
				// Only the current MON can still own a registration. Failure
				// handlers recheck each observed source after inspecting the error.
				c.core.Mu.Lock()
				source := c.core.Mon
				c.core.Mu.Unlock()
				if source != nil {
					err := source.Err()
					c.stopLogForFailedSession(source, err)
					c.stopMonSnapshotsForFailedSession(source, err)
				}
			},
			ResetSourcesLocked: func() {
				if w.log != nil {
					w.log.source = nil
				}
				c.resetMonSnapshotSourcesLocked()
			},
			AuthRejectedLocked: stop,
			ClosingLocked:      stop,
		}
	})
}
