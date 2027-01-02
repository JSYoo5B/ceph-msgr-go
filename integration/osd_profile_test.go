package integration_test

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
)

func profileFixture(t *testing.T) (*control.Client, context.Context, osdFixtureOracle, []byte) {
	t.Helper()
	if isReplicatedPGFixtureProfile() {
		return replicatedPGFixture(t)
	}
	return osdFixture(t)
}

func profileRequest(route osdFixtureOracle, ops ...osd.Operation) osd.Request {
	if isReplicatedPGFixtureProfile() {
		return replicatedPGRequest(route, ops...)
	}
	return osdObjectRequest(route, ops...)
}

func profilePlacement(t *testing.T, ctx context.Context, name string) osdFixtureOracle {
	t.Helper()
	if isReplicatedPGFixtureProfile() {
		return replicatedPGNative(t, ctx, name).Placement
	}
	return nativeMutation(t, ctx, map[string]any{"compare": false, "placement": true, "object": name, "namespace": ""}).Placement
}

func checkProfileReply(t *testing.T, reply osd.Reply, route osdFixtureOracle) {
	t.Helper()
	if isReplicatedPGFixtureProfile() {
		checkReplicatedPGReply(t, reply, route)
		return
	}
	checkOSDMetadata(t, reply, route)
}
