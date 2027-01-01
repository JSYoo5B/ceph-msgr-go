package ceph

// Health severities (health_status_t in include/health.h).
const (
	// HealthError reports an error.
	HealthError uint8 = 0
	// HealthWarn reports a warning.
	HealthWarn uint8 = 1
	// HealthOK reports healthy status.
	HealthOK uint8 = 2
)
