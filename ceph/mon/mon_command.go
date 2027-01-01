package mon

// SubscribeOnetime asks the MON to send just one update for this topic.
const SubscribeOnetime uint8 = 1

// SubscribeItem is one MMonSubscribe entry (ceph_mon_subscribe_item): the
// map name, the first epoch wanted (0: the latest) and the flags
// (SubscribeOnetime for a single update).
type SubscribeItem struct {
	What  string
	Start uint64
	Flags uint8
}
