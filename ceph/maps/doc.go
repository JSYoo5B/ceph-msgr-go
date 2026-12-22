// Package maps declares the decoded data of the MON and MGR maps and
// messages the library reads or sends: the MgrMap, the MMgrBeacon content and
// the opaque MOSDMap envelope. The types are plain wire values of the pinned
// Ceph v20.2.4 reference; decoding, version handling and admission are internal to
// this module, and the entry points in client/* and daemon/* send and
// receive these values. Nothing here applies a map.
package maps
