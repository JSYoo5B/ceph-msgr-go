package main

import (
	"context"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/moby/moby/api/types/network"
)

// The host-runtime relay listens inside the owned messenger-oracles container.
// Port 40000 was inside Linux's default ephemeral range (32768-60999), so a
// native oracle CLI socket in the same network namespace could hold it and
// the relay failed with "bind: address already in use". 30400 lies below that
// range and outside Ceph's MON (3300, 6789) and daemon (6800-7568) ports.
const (
	relayListenPort     = "30400"
	relayContainerPort  = relayListenPort + "/tcp"
	relayStartupTimeout = 60 * time.Second
	relayLogLimit       = 4096
)

// relayHostPorts are the host ports that Docker may publish the relay on. They lie
// below the default ephemeral range, from which Docker takes a port that nobody
// names. Docker keeps a position in that range for each host address and gives up
// after ten ports in use (libnetwork/drivers/bridge in Docker 28.0.4). The
// first request for 127.0.0.1 after the daemon started would therefore fail once ten
// ports are published on all addresses. The Ceph image of v17.2.8 exposes nine ports,
// and testcontainers publishes them for every daemon that names no port of its own.
const relayHostPorts = "20000-29999"

// relayPortBindings publishes the relay on the loopback address of the host.
func relayPortBindings() network.PortMap {
	return network.PortMap{network.MustParsePort(relayContainerPort): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: relayHostPorts}}}
}

// relayLogFailure returns nil for blank output. Before readiness, waitRelay
// treats any other output as a startup failure and reports bind errors separately.
func relayLogFailure(text string) error {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	if len(text) > relayLogLimit {
		text = text[:relayLogLimit]
	}
	if strings.Contains(text, "bind:") {
		return fmt.Errorf("fixture error: relay could not bind its container port %s: %s", relayContainerPort, text)
	}
	return fmt.Errorf("fixture error: relay failed before readiness: %s", text)
}

// waitRelay waits for the relay's ready file through the host side of the
// /out bind mount, and fails as soon as relay.log reports a fatal error.
func waitRelay(ctx context.Context, out string, timeout time.Duration) error {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		if _, err := os.Stat(filepath.Join(out, "relay.ready")); err == nil {
			return nil
		}
		if data, err := os.ReadFile(filepath.Join(out, "relay.log")); err == nil {
			if failure := relayLogFailure(string(data)); failure != nil {
				return failure
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("fixture relay readiness: %w", ctx.Err())
		case <-deadline.C:
			return fmt.Errorf("fixture error: relay did not become ready within %v", timeout)
		case <-time.After(100 * time.Millisecond):
		}
	}
}
