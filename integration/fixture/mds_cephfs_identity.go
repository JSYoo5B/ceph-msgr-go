package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

// Journal the intent before creation and retain even a partial handle.
// Only Go clients need a key file. The native oracle reads its key on stdin.
type cephFSIdentity struct {
	name    string
	caps    ceph.ClientCaps
	intent  *bool
	client  **ceph.ClientConfig
	keyFile string
	keyring bool
}

func (c *fixtureCluster) provisionCephFS(ctx context.Context, journal func() error, identities ...cephFSIdentity) error {
	for _, id := range identities {
		*id.intent = true
		if err := journal(); err != nil {
			return err
		}
		client, err := c.cluster.CreateClient(ctx, id.name, id.caps)
		*id.client = client
		if err != nil {
			return fmt.Errorf("create %s: %w", id.name, err)
		}
		ring, err := connectionKeyring(client.ConnectionConfig())
		if err != nil {
			return err
		}
		key, err := mdsSessionsKeyringSecret(ring)
		if err != nil {
			return err
		}
		if id.keyFile == "" {
			continue
		}
		if err := os.WriteFile(id.keyFile, []byte(key+"\n"), 0600); err != nil {
			return err
		}
		if id.keyring {
			if err := os.WriteFile(id.keyFile+"ring", ring, 0600); err != nil {
				return err
			}
		}
	}
	return nil
}

func cephFSRemover(ctx context.Context, scenario string, fail func(error)) func(*ceph.ClientConfig, bool, string) bool {
	return func(config *ceph.ClientConfig, intent bool, label string) bool {
		if config == nil {
			if intent {
				fail(fmt.Errorf("%s %s identity creation outcome is unknown", scenario, label))
			}
			return !intent
		}
		call, stop := context.WithTimeout(ctx, identityRemoveBound)
		defer stop()
		err := config.Remove(call)
		fail(err)
		return err == nil
	}
}

const identityRemoveBound = 15 * time.Second

func (c *fixtureCluster) checkCephFSTarget(ctx context.Context, owned mdsFreshDaemon) error {
	s := c.mdsFresh
	current, err := c.readMDSFreshOracle(ctx)
	if err != nil {
		return err
	}
	if current.FSID != s.oracle.FSID || current.FSCID != s.oracle.FSCID || current.MDS.GID != owned.GID || current.MDS.Endpoint != owned.Endpoint || current.MDS.Nonce != owned.Nonce ||
		current.MDS.Incarnation != owned.Incarnation || current.MDS.Name != owned.Name || current.MDS.Rank != 0 || current.MetadataPool != s.oracle.MetadataPool || !reflect.DeepEqual(current.DataPools, s.oracle.DataPools) {
		return errors.New("MDS CephFS native target changed during the owned action")
	}
	return nil
}

func (c *fixtureCluster) ownedMDSCommand(ctx context.Context, daemon *cephfs.MDS, timeout time.Duration, limit int, args ...string) ([]byte, error) {
	argv := append([]string{"ceph", "--admin-daemon", "/var/run/ceph/ceph-mds." + daemon.DaemonName + ".asok"}, args...)
	process, err := c.cluster.RunNativeCommand(ctx, daemon.Container, ceph.NativeCommand{Argv: argv, Timeout: timeout, MaxStdout: limit, MaxStderr: 16 << 10,
		Label: "owned MDS admin socket " + args[0]})
	if err := recipeError(fmt.Sprintf("owned MDS admin socket %v", args), process, err); err != nil {
		return nil, err
	}
	return bytes.TrimSpace(process.Stdout), nil
}
