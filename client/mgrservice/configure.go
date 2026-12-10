package mgrservice

import "time"

// Configure is the latest statistics configuration an MGR pushed
// (MMgrConfigure). Service.Configure returns it for a CLIENT service
// registration, and the OSD and MDS daemon roles (packages daemon/osd and daemon/mds) report it
// from their MGR sessions.
type Configure struct {
	StatsPeriod    time.Duration // 0 means the MGR asks for no reports
	StatsThreshold uint32
	// Extension holds raw configuration this client does not interpret.
	Extension []byte
}
