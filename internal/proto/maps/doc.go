// Package maps encodes and decodes shared map traffic and builds subscriptions.
// It reads MON and MGR maps, handles opaque MOSDMap envelopes, encodes and
// decodes MMgrBeacon and builds MDS and FSMap subscriptions. Session management
// and placement decisions belong to callers.
package maps
