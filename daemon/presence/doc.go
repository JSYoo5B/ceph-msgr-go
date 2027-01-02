// Package presence provides shared daemon session state, MGR protocol
// listeners and peer messages. A Listener authenticates incoming peers
// and delivers sessions to the consumer, which decides what to accept
// and supplies the role's data and responses.
//
// MGR, OSD and MDS roles maintain their MON session and global ID.
// On loss or refusal of an in-session authentication request they hunt
// again, trying the lost endpoint last. A timeout mixed with a refusal
// permits another hunt. Explicit authentication refusal by every target
// ends the role. State.Err reports the terminal cause. A replacement MON
// session needs a new handle and new consumer subscriptions.
//
// Inbound peer queue overflow matches messenger.ErrLimitExceeded.
// A daemon command that fails after transmission starts returns a
// messenger.OutcomeUnknownError. The daemon may have executed the command.
// No role sends it again automatically.
package presence
