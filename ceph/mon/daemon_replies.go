package mon

// MonCommandReply is a decoded MMonCommandAck as a daemon role receives it:
// the signed result and the status string. The output is the message's Data.
type MonCommandReply struct {
	Result int32
	Status string
}

// MapVersion is a decoded MMonGetVersionReply: the newest committed version of
// the queried map and the oldest the MON still keeps.
type MapVersion struct {
	Newest, Oldest uint64
}
