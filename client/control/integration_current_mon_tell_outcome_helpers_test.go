package control_test

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// Select only an owned bootstrap endpoint. The authenticated map still governs
// later recovery; this is not a persistent pin or a product routing policy.
func currentMonTellBootstrap(options control.Options, target string) (control.Options, error) {
	if !monTellTargets[target] {
		return control.Options{}, errors.New("current MON Tell requires an owned MON name")
	}
	endpoint := testcluster.PeerEndpoint("mon." + target)
	if endpoint == "" {
		return control.Options{}, errors.New("current MON Tell requires the owned MON endpoint")
	}
	_, role, err := testcluster.SplitPeer(endpoint)
	if err != nil || role != "mon."+target {
		return control.Options{}, errors.New("current MON Tell bootstrap endpoint is not the owned target")
	}
	options.Monitors = []string{endpoint}
	return options, nil
}

func writeCurrentMonTellOutcomeIdentity(t *testing.T, control string, identity monTellOutcomeIdentity) {
	t.Helper()
	value := struct {
		Channel string `json:"channel"`
		monTellOutcomeIdentity
	}{Channel: "current-mon", monTellOutcomeIdentity: identity}
	writeOutcomeIdentity(t, control, "mon-current-tell-outcome-identity.json", value)
}
