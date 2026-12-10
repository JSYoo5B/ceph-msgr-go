package cephmsgr

import "time"

// MgrServiceConfigure is the latest statistics configuration an MGR pushed
// (MMgrConfigure). The OSD and MDS daemon roles of this package report it
// from their MGR sessions, and mgrservice.Service.Configure returns it for a
// CLIENT service registration.
type MgrServiceConfigure struct {
	StatsPeriod    time.Duration // 0 means the MGR asks for no reports
	StatsThreshold uint32
	// Extension holds raw configuration this client does not interpret.
	Extension []byte
}
