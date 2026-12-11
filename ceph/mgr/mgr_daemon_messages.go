package mgr

// MgrDaemonOpen is a received MMgrOpen (header versions 1 to 3).
// Metadata and Status are present only for a service daemon; nil means
// absent. Config and ConfigDefaults are the raw config_bl and
// config_defaults_bl buffers.
type MgrDaemonOpen struct {
	Version                 uint16
	DaemonName, ServiceName string
	ServiceDaemon           bool
	Metadata, Status        map[string]string
	Config, ConfigDefaults  []byte
}

// MgrDaemonUpdate is a received MMgrUpdate (header versions 1 and 2).
// Metadata and Status are present only with NeedMetadataUpdate.
type MgrDaemonUpdate struct {
	Version                 uint16
	DaemonName, ServiceName string
	NeedMetadataUpdate      bool
	Metadata, Status        map[string]string
}

// MgrPerfCounterType is one PerfCounterType declaration (structure 3/1):
// Type is the perfcounter_type_d bit set, Unit the unit_t byte. A version 1
// declaration carries no priority, which then reads as native's default
// PRIO_USEFUL (5); a version below 3 carries no unit (zero).
type MgrPerfCounterType struct {
	Version                 uint8
	Path, Description, Nick string
	Type, Priority, Unit    uint8
}

// MgrHealthMetric is one DaemonHealthMetric (structure 1/1): the
// daemon_metric type byte and its 64-bit value (two packed 32-bit halves
// for some types, which are not split here).
type MgrHealthMetric struct {
	Type  uint8
	Value uint64
}

// MgrOpaqueEntry is one entry of an OSD performance-metric map, each side
// its complete encoding: in a report, an OSDPerfMetricQuery and an
// OSDPerfMetricReport (each a 1/1 structure); in a configure, an
// OSDPerfMetricQuery and its OSDPerfMetricLimits (a u32 count of 1/1
// OSDPerfMetricLimit structures).
type MgrOpaqueEntry struct {
	Key, Value []byte
}

// MgrMetricPayload is a MetricReportMessage or MetricConfigMessage: the
// variant type (0 OSD, 1 MDS) and its complete 1/1 payload structure.
type MgrMetricPayload struct {
	Type    uint32
	Payload []byte
}

// MgrDaemonReport is a received MMgrReport (header versions 1 to 9).
// Packed is the packed counter buffer as sent, its 1/1 envelope included;
// it is read against the connection's declarations by MgrCounterSchema.
// Status and TaskStatus are optional: nil means absent, a non-nil empty
// map present and empty. MetricReport is nil when absent.
type MgrDaemonReport struct {
	Version              uint16
	DaemonName           string
	ServiceName          string
	Declare              []MgrPerfCounterType
	Undeclare            []string
	Packed               []byte
	Status               map[string]string
	HealthMetrics        []MgrHealthMetric
	Config               []byte
	OSDPerfMetricReports []MgrOpaqueEntry
	TaskStatus           map[string]string
	MetricReport         *MgrMetricPayload
}

// MgrCounterValue is one packed counter of a report: its declared path and
// type, its value, and for a LONGRUNAVG counter its two average counts
// (native MgrClient writes avgcount and avgcount2; the native receiver keeps
// only the first).
type MgrCounterValue struct {
	Path                       string
	Type                       uint8
	Value, AvgCount, AvgCount2 uint64
}

// MgrConfigureData is the content of an MMgrConfigure the MGR sends:
// statistics period (seconds; 0 stops reporting) and threshold (the lowest
// counter priority reported), OSD perf-metric queries with their limits,
// and an optional metric configuration variant, all the consumer's.
type MgrConfigureData struct {
	StatsPeriod, StatsThreshold uint32
	OSDPerfMetricQueries        []MgrOpaqueEntry
	MetricConfig                *MgrMetricPayload
}
