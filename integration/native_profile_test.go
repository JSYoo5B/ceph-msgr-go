package integration_test

import (
	"context"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type testProfile struct {
	AuthEpoch            string
	ExpireTickets        string
	IdleSessions         string
	ConnectionMode       string
	KeyType              string
	MappedIPv6           string
	MDSCephFS            string
	MDSCephFSCompletion  string
	MDSCephFSData        string
	MDSCephFSRanks       string
	MDSCephFSRanksReplay string
	MDSCommands          string
	MDSFresh             string
	MDSSessions          string
	MGRCount             string
	MGRService           string
	ModeRejection        string
	MonFreeze            string
	MonPing              string
	NativeMGRPreparation string
	OSD                  string
	OSDCachePools        string
	OSDProfile           string
	OSDReplicas          string
	OSDSoak              string
	OSDStore             string
	Proxy                string
	RBD                  string
	ServiceCipher        string
	ShortTickets         string
	SourceSHA            string
}

// Read at the point of use so tests can override the environment.
func nativeProfile() testProfile {
	return testProfile{
		AuthEpoch:            os.Getenv("CEPH_MSGR_TEST_AUTH_EPOCH"),
		ExpireTickets:        os.Getenv("CEPH_MSGR_TEST_EXPIRE_TICKETS"),
		IdleSessions:         os.Getenv("CEPH_MSGR_TEST_IDLE_SESSIONS"),
		ConnectionMode:       os.Getenv("CEPH_MSGR_TEST_CONNECTION_MODE"),
		KeyType:              os.Getenv("CEPH_MSGR_TEST_KEY_TYPE"),
		MappedIPv6:           os.Getenv("CEPH_MSGR_TEST_MAPPED_IPV6"),
		MDSCephFS:            os.Getenv("CEPH_MSGR_TEST_MDS_CEPHFS"),
		MDSCephFSCompletion:  os.Getenv("CEPH_MSGR_TEST_MDS_CEPHFS_COMPLETION"),
		MDSCephFSData:        os.Getenv("CEPH_MSGR_TEST_MDS_CEPHFS_DATA"),
		MDSCephFSRanks:       os.Getenv("CEPH_MSGR_TEST_MDS_CEPHFS_RANKS"),
		MDSCephFSRanksReplay: os.Getenv("CEPH_MSGR_TEST_MDS_CEPHFS_RANKS_REPLAY"),
		MDSCommands:          os.Getenv("CEPH_MSGR_TEST_MDS_COMMANDS"),
		MDSFresh:             os.Getenv("CEPH_MSGR_TEST_MDS_FRESH"),
		MDSSessions:          os.Getenv("CEPH_MSGR_TEST_MDS_SESSIONS"),
		MGRCount:             os.Getenv("CEPH_MSGR_TEST_MGR_COUNT"),
		MGRService:           os.Getenv("CEPH_MSGR_TEST_MGR_SERVICE"),
		ModeRejection:        os.Getenv("CEPH_MSGR_TEST_MODE_REJECTION"),
		MonFreeze:            os.Getenv("CEPH_MSGR_TEST_MON_FREEZE"),
		MonPing:              os.Getenv("CEPH_MSGR_TEST_MON_PING"),
		NativeMGRPreparation: os.Getenv("CEPH_MSGR_TEST_NATIVE_MGR_PREPARATION"),
		OSD:                  os.Getenv("CEPH_MSGR_TEST_OSD"),
		OSDCachePools:        os.Getenv("CEPH_MSGR_TEST_OSD_CACHE_POOLS"),
		OSDProfile:           os.Getenv("CEPH_MSGR_TEST_OSD_PROFILE"),
		OSDReplicas:          os.Getenv("CEPH_MSGR_TEST_OSD_REPLICAS"),
		OSDSoak:              os.Getenv("CEPH_MSGR_TEST_OSD_SOAK"),
		OSDStore:             os.Getenv("CEPH_MSGR_TEST_OSD_STORE"),
		Proxy:                os.Getenv("CEPH_MSGR_TEST_PROXY"),
		RBD:                  os.Getenv("CEPH_MSGR_TEST_RBD"),
		ServiceCipher:        os.Getenv("CEPH_MSGR_TEST_SERVICE_CIPHER"),
		ShortTickets:         os.Getenv("CEPH_MSGR_TEST_SHORT_TICKETS"),
		SourceSHA:            os.Getenv("CEPH_MSGR_TEST_SOURCE_SHA"),
	}
}

func (p testProfile) ordinaryAuthentication() bool {
	return p.AuthEpoch != "1" && p.ExpireTickets != "1" && p.IdleSessions != "1" && p.ShortTickets != "1" && p.MappedIPv6 != "1"
}

func (p testProfile) freshLegacyMDS() bool {
	return p.MDSFresh == "1" && p.OSDProfile == "legacy-v6"
}

func (p testProfile) blueStore(topology string) bool {
	return p.OSDReplicas == topology && p.OSDStore == "bluestore"
}

func stockFixture(t *testing.T, listener bool) string {
	t.Helper()
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	p := nativeProfile()
	if dir == "" || p.MGRCount != "2" || p.OSD != "1" {
		t.Skip("requires the disposable OSD and two-MGR fixture")
	}
	if listener && testcluster.HostRelay() {
		t.Skip("stock daemons cannot dial a host-native listener")
	}
	requireUsableFixture(t, dir)
	return dir
}

// pollAgain allows a final observation after sleeping up to the deadline.
func pollAgain(deadline time.Time, interval time.Duration) bool {
	return pollAgainContext(context.Background(), deadline, interval)
}

// A zero interval checks the budget when the observation itself blocks.
func pollAgainContext(ctx context.Context, deadline time.Time, interval time.Duration) bool {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return false
	}
	if interval <= 0 {
		return ctx.Err() == nil
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(min(remaining, interval)):
		return ctx.Err() == nil
	}
}

// Stop on cancellation before the caller reports a local observation timeout.
func pollAgainOrFail(t *testing.T, ctx context.Context, deadline time.Time, interval time.Duration, what string) bool {
	t.Helper()
	again := pollAgainContext(ctx, deadline, interval)
	if err := ctx.Err(); err != nil {
		t.Fatal(what, err)
	}
	return again
}

func TestPollAgainAllowsOneFinalObservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		deadline := time.Now().Add(time.Second)
		if pollAgainContext(ctx, deadline, time.Minute) {
			t.Fatal("retried after cancellation")
		}
		during, stop := context.WithCancel(t.Context())
		defer stop()
		time.AfterFunc(time.Millisecond, stop)
		if pollAgainContext(during, deadline, time.Minute) || during.Err() != context.Canceled || !time.Now().Before(deadline) {
			t.Fatal("did not stop during a cancelled pause")
		}
		if !pollAgain(deadline, time.Minute) || !time.Now().Equal(deadline) {
			t.Fatal("expected a final observation at the deadline")
		}
		if pollAgain(deadline, time.Minute) {
			t.Fatal("continued polling after the final observation")
		}
	})
}

func waitFor(t *testing.T, ctx context.Context, label string, ok func() bool) {
	t.Helper()
	for !ok() {
		select {
		case <-ctx.Done():
			t.Fatal("timed out waiting for", label)
		case <-time.After(100 * time.Millisecond):
		}
	}
}
