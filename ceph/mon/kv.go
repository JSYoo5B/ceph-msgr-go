package mon

// KVData is MKVData 1/1, a MON's answer to a kv:<prefix> subscription: every
// key under Prefix at Version, or with Incremental the changes since the
// subscribed version. An incremental without entries only moves the version.
// Entries ascend strictly by Key, the full key including Prefix. The sender
// supplies the version and prefix policy. The encoder accepts at most 1<<20
// entries and bounds the entire message, including keys and values, by the
// session frame limit. Keep entries and values unchanged during a send.
type KVData struct {
	Version     uint64
	Prefix      string
	Incremental bool
	Entries     []KVEntry
}

// KVEntry is one key with its value, or with Deleted the key's removal. An
// empty Value of a key that is not Deleted is an existing, empty value.
type KVEntry struct {
	Key     string
	Value   []byte
	Deleted bool
}
