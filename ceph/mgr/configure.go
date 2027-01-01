package mgr

import "time"

// Configure is the latest statistics configuration an MGR pushed
// (MMgrConfigure). mgrservice.Service.Configure returns it for a CLIENT service
// registration, and the MON, MGR, OSD and MDS daemon roles report it
// from their MGR sessions.
type Configure struct {
	StatsPeriod    time.Duration // 0 means the MGR asks for no reports
	StatsThreshold uint32
	// Extension holds raw configuration the receiver does not interpret.
	Extension []byte
}
