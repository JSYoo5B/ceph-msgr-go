package integration_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"

	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// settleReplicas calls write, which writes another object of a PG, as often as
// the replicas of the PG need to serve every earlier write. A replica serves an
// object whose last write is not newer than the committed point that the primary
// sent with its latest write.
//
// From Tentacle on that point (pg_committed_to) includes every write that was
// acknowledged before, and a new interval starts it at the last update, so one
// later write is enough. Before Tentacle it is min_last_complete_ondisk, the
// oldest last_complete that an acting member reported. A replica reports the value
// from before it logged the write, so the point is one write behind and two later
// writes are needed. A new interval starts it at zero, which also takes two. A
// member that misses an object holds it back until recovery, however many writes
// follow.
//
// Determined from src/osd/PeeringState.cc (can_serve_replica_read, activate,
// calc_min_last_complete_ondisk) and src/osd/ReplicatedBackend.cc (do_repop) at
// v18.2.7, v19.2.8 and v20.2.6.
func settleReplicas(write func()) {
	write()
	if !testcluster.RunsCeph(20) {
		write()
	}
}

// BALANCE_READS and LOCALIZE_READS let any acting-set member serve a read-only
// vector. Native observation supplies the expected bytes and attributes.
//
// One vector of Read, Stat and GetXattr is read from each acting-set member
// with each flag; bytes, the attribute and the receipt user version must equal
// the native values. A read without a flag at a replica gets no reply within
// the wait, and a write vector carrying a flag is refused before submission.
// Not verified: EC replica reads, reads racing an in-flight write, other read
// opcodes, MemStore, and automatic replica selection or EAGAIN redirect to the
// primary (the caller decides).
//
//ceph:cluster key_type=aes osd=1 osd_store=bluestore osd_replicas=3 run=^TestCephOSD(ReplicaRead|ReplicaReadBounce|ReplicaReadPrimaryFailover)Integration$
//ceph:cluster key_type=aes osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8 run=^TestCephOSD(ReplicaRead|ReplicaReadBounce|ReplicaReadPrimaryFailover)Integration$
//scenario:covers CLIENT to OSD
func TestCephOSDReplicaReadIntegration(t *testing.T) {
	if nativeProfile().OSDReplicas != "3" {
		t.Skip("requires three replicas")
	}
	c, _, base, _ := profileFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
	defer cancel()
	pools := createOwnedPools(t, ctx, base, 1)
	const object = "replica-read-object"
	data := []byte{0, 0xff, 'r', 'e', 'p', 'l', 'i', 'c', 'a', 10, 1, 2, 3, 4, 5, 6, 7, 8}
	attrs := []nativeXattrEntry{{Name: []byte("replica-attr"), Value: []byte{0xff, 0, 'R'}}}
	seeded := poolSeed(t, ctx, 1, object, "", data, attrs)
	primaryRoute := poolPlace(t, ctx, 1, object, "")
	if len(primaryRoute.Acting) != 3 || primaryRoute.ID != primaryRoute.PrimaryID {
		t.Fatalf("expected a healthy three-replica placement: %+v", primaryRoute)
	}
	// Replicas answer -EAGAIN until the later writes of settleReplicas. Seeding
	// another object of the PG makes two of them on every release: the seed first
	// removes the absent object, and the primary logs that failed removal too.
	for i := 0; ; i++ {
		if i == 200 {
			t.Fatal("no second object name maps to the seed's PG")
		}
		filler := fmt.Sprintf("replica-read-filler-%d", i)
		if poolPlace(t, ctx, 1, filler, "").PGID == primaryRoute.PGID {
			poolSeed(t, ctx, 1, filler, "", []byte("filler"), nil)
			break
		}
	}
	for _, id := range primaryRoute.Acting {
		id := id
		route := poolPlaceOn(t, ctx, 1, object, "", &id)
		if route.ID != id || route.PrimaryID != primaryRoute.ID || route.Address == "" {
			t.Fatal("native replica routing differs", route)
		}
		replica := id != primaryRoute.ID
		connection := mutationConnection(t, c, ctx, route)
		send := func(timeout time.Duration, configure func(*osd.Request), ops ...osd.Operation) (osd.Reply, error) {
			r := pools.request(route, ops...)
			if r.Placement != nil {
				r.Placement.Primary = route.PrimaryID
			}
			configure(&r)
			callCtx, stop := context.WithTimeout(ctx, timeout)
			defer stop()
			return connection.Request(callCtx, r)
		}
		read := osd.Operation{Code: osd.Read, Length: uint64(len(data) + 8)}
		stat := osd.Operation{Code: osd.Stat}
		attr := osd.Operation{Code: osd.GetXattr, Xattr: osd.XattrInput{Name: "replica-attr", MaxOutputBytes: 64}}
		for _, flag := range []struct {
			name      string
			configure func(*osd.Request)
		}{
			{name: "balance", configure: func(r *osd.Request) { r.BalanceReads = true }},
			{name: "localize", configure: func(r *osd.Request) { r.LocalizeReads = true }},
		} {
			reply, err := awaitReplicaRead(func() (osd.Reply, error) { return send(20*time.Second, flag.configure, read, stat, attr) })
			if err != nil {
				t.Fatalf("osd.%d (replica=%v) %s read: %v", id, replica, flag.name, err)
			}
			if len(reply.Operations) != 3 || !bytes.Equal(reply.Operations[0].Data, data) || !bytes.Equal(reply.Operations[2].Data, attrs[0].Value) || reply.UserVersion != seeded.Version {
				t.Fatalf("osd.%d %s read differs from native: %+v", id, flag.name, reply.Operations)
			}
		}
		if replica {
			if isReplicatedPGFixtureProfile() {
				reply, err := send(4*time.Second, func(*osd.Request) {}, read)
				if !localOSDRefusal(reply, err, cephosd.ErrRequest) {
					t.Fatalf("osd.%d accepted an unflagged read with another primary: %v", id, err)
				}
			}
			// Deliberately misroute a read to the replica as if it were
			// primary. With the real primary the v8 client refuses locally.
			reply, err := send(4*time.Second, func(r *osd.Request) {
				if r.Placement != nil {
					r.Placement.Primary = id
				}
			}, read)
			if reply.Submission.Transaction == 0 || !unansweredOSDRead(err) {
				t.Fatalf("osd.%d unflagged read: expected a submitted read and uncertain timeout, got %v", id, err)
			}
		}
		t.Logf("osd.%d replica=%v served both flagged reads", id, replica)
		_ = connection.Close()
	}
	t.Run("misuse is refused before submission", func(t *testing.T) {
		o := mutationConnection(t, c, ctx, primaryRoute)
		defer cleanuptest.Close(o)
		w := pools.request(primaryRoute, osd.Operation{Code: osd.WriteFull, Length: 1, Data: []byte{1}})
		w.ModificationTime = osd.Time{Seconds: 1700000900}
		w.BalanceReads = true
		if reply, err := o.Request(ctx, w); !localOSDRefusal(reply, err, cephosd.ErrRequest) {
			t.Fatal("a write carried a replica-read flag", err)
		}
	})
}

// Only a known EAGAIN can be retried while the replica catches up.
func awaitReplicaRead(read func() (osd.Reply, error)) (osd.Reply, error) {
	deadline := time.Now().Add(30 * time.Second)
	for {
		reply, err := read()
		var server *osd.Error
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &server) || errors.As(err, &unknown) || server.Code != -11 || reply.Code != -11 || !pollAgain(deadline, 200*time.Millisecond) {
			return reply, err
		}
	}
}
