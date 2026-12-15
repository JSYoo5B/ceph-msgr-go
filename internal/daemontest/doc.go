// Package daemontest holds the test doubles the daemon roles' tests share
// (packages daemon/mgr, daemon/osd and daemon/mds): a synthetic MON, an
// OSD-shaped test peer and small network and context helpers. It is
// imported only from _test.go files; package daemon/presence's own tests
// cannot import it.
package daemontest
