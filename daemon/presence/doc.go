// Package presence provides shared daemon session state, MGR protocol
// listeners and peer messages. A Listener authenticates incoming peers
// and delivers sessions to the consumer, which decides what to accept
// and supplies the role's data and responses.
//
// Inbound peer queue overflow matches messenger.ErrLimitExceeded.
// A daemon command that fails after transmission starts returns a
// messenger.OutcomeUnknownError. The daemon may have executed the command.
// No role sends it again automatically.
package presence
