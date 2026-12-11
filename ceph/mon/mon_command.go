package mon

// SubscribeItem is one MMonSubscribe entry (ceph_mon_subscribe_item): the
// map name, the first epoch wanted (0: the latest) and the flags
// (CEPH_SUBSCRIBE_ONETIME 1).
type SubscribeItem struct {
	What  string
	Start uint64
	Flags uint8
}
