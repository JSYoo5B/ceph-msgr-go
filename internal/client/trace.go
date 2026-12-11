package client

import (
	"context"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// AuthTraceContextKey carries *AuthTraceHooks in the context passed to Start.
//
// These nil-default private hooks support test-only consumer provenance. They
// are not a diagnostic API. Epochs are cached authenticated map observations;
// ticket receipt identities mean local parsing, never native key generations.
// Callbacks run outside Core.Mu and may read the owner's Snapshot, but must
// not call Close synchronously: they can run on a worker Close must join.
// They must not retain credentials or payloads. Installation delivery can
// follow selection; observers must join by receipt identity rather than
// callback delivery order. A local protocol write alone does not show server
// acceptance. Stock Ceph does not expose which key the MGR verifier selected,
// so native rotating-key generations are not observed.
type AuthTraceContextKey struct{}

// AuthTraceHooks observe ticket installation and MGR handshakes; see
// AuthTraceContextKey.
type AuthTraceHooks struct {
	Cycle     *atomic.Int64
	Installed func(AuthIssuerObservation, *cephx.Client)
	Manager   func(int, *cephx.Client, cephmaps.Mgr, ceph.Address, messenger.Authenticator) (messenger.Authenticator, func(error))
}

// AuthIssuerObservation identifies the MON session whose admission installed
// a ticket set.
type AuthIssuerObservation struct {
	Cycle    int
	Sequence uint64
	Session  *messenger.Session
	Endpoint string
	MonMap   maps.Mon
}

func authTraceFromContext(ctx context.Context) *AuthTraceHooks {
	hooks, _ := ctx.Value(AuthTraceContextKey{}).(*AuthTraceHooks)
	return hooks
}
