package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
	tcnetwork "github.com/testcontainers/testcontainers-go/network"
)

// The test container also hosts a Go replica. Only that container joins
// the second bridge. The independent librados client stays on public.
var capOSDRoleNetwork = defineCapability("osd-role-network",
	"attach the Go replica to the stock cluster bridge alongside its public bridge",
	"+osd-role-peering IP_FAMILY=6 MAPPED_IPV6=0 OSD_STORE=memstore", nil)

func osdReplicaNetwork(cluster *ceph.Container) (testcontainers.ContainerCustomizer, error) {
	facts, err := ceph.FactsOf(cluster)
	if err != nil {
		return nil, err
	}
	if !facts.HasSeparateClusterNetwork || facts.ClusterNetworkName == "" || facts.ClusterNetworkName == facts.NetworkName {
		return nil, errors.New("missing separate OSD cluster bridge")
	}
	return tcnetwork.WithNetworkName(nil, facts.ClusterNetworkName), nil
}

// The output token comes only from the Go OSD's MCommandReply.
const osdNetworkClient = `import rados, sys
c = rados.Rados(conffile='/etc/ceph/ceph.conf', name='client.admin', conf={'rados_osd_op_timeout':'30'})
c.connect(timeout=30)
try:
    code, data, status = c.osd_command(int(sys.argv[1]), '{"prefix":"version"}', b'')
    if code or data != b'network-reply':
        raise SystemExit('wrong OSD network reply')
finally:
    c.shutdown()
`

func (c *fixtureCluster) controlOSDNetwork(ctx context.Context, _ string, fields []string) error {
	if !c.profile.admits(capOSDRoleNetwork) || len(fields) != 2 {
		return errors.New("OSD network client not admitted")
	}
	id, err := strconv.ParseUint(fields[1], 10, 31)
	if err != nil || id == 0 {
		return errors.New("invalid Go OSD ID")
	}
	target, err := c.cluster.ClientContainer(ctx)
	if err != nil {
		return err
	}
	result, err := c.cluster.RunNativeCommand(ctx, target, ceph.NativeCommand{Argv: []string{"python3", "-c", osdNetworkClient, fields[1]}, Timeout: 75 * time.Second, MaxStdout: 4096, MaxStderr: 4096, Label: "public OSD command"})
	if err != nil {
		return err
	}
	if !result.Complete() || result.ExitCode != 0 {
		return fmt.Errorf("public OSD command exit=%d complete=%t: %s", result.ExitCode, result.Complete(), result.Stderr)
	}
	return nil
}

var _ = defineRequestControl("osd-network-client", controlAfterRanked, (*fixtureCluster).controlOSDNetwork)
