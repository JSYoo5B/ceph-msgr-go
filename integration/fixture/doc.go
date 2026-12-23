// Command fixture runs disposable Ceph clusters for integration tests.
// Its nested module keeps Testcontainers and native Ceph oracles
// outside the product module's dependency graph.
//
// The run command starts the selected suites or routes a native RGW checkpoint to the
// fixture tests. The serve command exposes a private directory to a host
// runner. Only run supports sequence and suite_part.
// Wait for provider.ready before reading test-environment.json.
// The provider.unstarted marker records failure before acquisition.
// On failure, request provider.diagnostics and wait for
// provider.diagnostics.done. After successful suites, request provider.finish
// and wait for provider.finished to confirm MDS, RBD and cache-pool checks
// and reconciliation. Watch for provider.error and provider.stopped during
// both waits because a failed request terminates the provider.
// Request shutdown through provider.stop and check provider.stopped,
// provider.error and provider.cleanup.error before discarding the directory.
//
// The controller owns its disposable cluster and terminates it on exit.
// Keep credentials and control files private. Only the selected diagnostics
// and cleanup receipts belong in the diagnostics directory. A cleanup error
// requires inspection even when the tests passed.
//
// The probe-osd-ignore-cache command checks the isolated cache profile. The following
// offline encoders use disposable build containers. The caller owns the
// proof file and any explicit cache and must serialize access to that cache.
//
//   - encode-osd-mutations
//   - encode-osd-xattrs
//   - encode-osd-writesame
//   - encode-osd-u64-xattrs
//   - encode-osd-omap
//   - encode-osd-omap-writes
//   - encode-osd-omap-cmp
//   - encode-osd-omap-range
//   - encode-osd-call
//   - encode-osd-alloc-hint
//   - encode-osd-snap
//   - encode-osd-truncate
//   - encode-osd-watchers
//   - encode-osd-mapext
//   - encode-osd-checksum
//   - encode-osd-sparse-read
//   - encode-osd-pg-list
//   - encode-osd-watch-notify
//   - encode-osd-backoff
//   - encode-osd-request-v8
//   - encode-osd-pg-list-v8
//   - encode-osd-reply-v8
//   - encode-mds-maps
//   - encode-mds-sessions
//   - encode-mds-requests
//   - encode-mds-caps
//   - encode-mds-reconnect
package main
