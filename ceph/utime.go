package ceph

// UTime is a utime_t: seconds and nanoseconds, without host-time conversion.
type UTime struct{ Seconds, Nanoseconds uint32 }
