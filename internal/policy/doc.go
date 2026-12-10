// Package policy is the Ceph side of package messenger: the role policies
// and the CephX plugins that the messenger engine takes as parameters.
//
// It holds the feature masks each Ceph role advertises and requires on
// each session type, with the classification of every bit, the CRUSH
// admission bits, the identities the roles present (HELLO entity type and
// CLIENT_IDENT numeric name), the identity binding of accepted peers, the
// handshake variants of the roles (lossy, fresh and resumed MDS, daemon,
// mon-mgrc) expressed as messenger.DialConfig, the request-to-reply
// message types sessions take as messenger.Config.Replies, and the
// adapters that make internal/cephx a messenger.Authenticator and
// messenger.Verifier.
// Nothing here frames or encodes Messenger traffic; the messenger does.
package policy
