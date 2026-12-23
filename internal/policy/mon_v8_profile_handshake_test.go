package policy

import "github.com/JSYoo5B/ceph-msgr-go/messenger"

// Synthetic authentication transcript proofs exercise the MON handshake
// policy without claiming native Ceph admission or object interoperability.
type replicatedPGV8MONHandshakeAuth struct {
	MonAuth
	fixture fixtureAuth
}

func (a replicatedPGV8MONHandshakeAuth) Initial() ([]byte, error)      { return a.fixture.Initial() }
func (a replicatedPGV8MONHandshakeAuth) More(p []byte) ([]byte, error) { return a.fixture.More(p) }
func (a replicatedPGV8MONHandshakeAuth) Done(id uint64, p []byte, secret bool) (messenger.SessionKey, []byte, error) {
	return a.fixture.Done(id, p, secret)
}
