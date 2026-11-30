package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// The mgr-vip control lets one test move a fixture-owned IPv4 address (the
// VIP) between the network namespaces of the two stock MGR containers and
// point those MGRs' public_addr at it (#140).
//
// Pinned ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc: a stock MGR binds
// its daemon server only when it becomes active, with the address
// pick_addresses selects from public_addr, and calls bindv without a separate
// advertised vector; the beacon (src/mgr/MgrStandby.cc) publishes that
// messenger's bound vector. So the VIP must be local to the MGR's namespace
// before MON promotes it, and public_addr (a startup option,
// src/common/options/global.yaml.in) is set before the MGR container starts.
//
// The helper that changes a namespace is an idle container that joins the
// MGR container's network namespace with only NET_ADMIN, the mechanism the
// provider uses for its zone routes (ceph-testcontainers-go v1.0.1
// ceph/zone_boundary.go); the stock Ceph image has no ip(8), so the helper
// runs the provider's netem helper image, pinned to the digest of its
// extension-netem-v1 manifest list, which ships iproute2. A Docker stop and
// start gives a container a new namespace, so a helper belongs to one start
// of its MGR container (State.StartedAt) and is replaced after a restart.
//
// No gratuitous ARP is sent after a move: neighbours resolve the VIP again
// through the kernel's own neighbour state machine, and the test records how
// long that took.
//
// Requests are "<id> <action> <label> [args]":
//
//	plan <label>                   choose the VIP and port and check the IPAM
//	config <label> <mgr> set       set mgr.<mgr> public_addr to VIP:port
//	config <label> <mgr> restore   restore that entry (override.ConfigHandle)
//	assign <label> <mgr>           add VIP/32 to that MGR's namespace
//	remove <label> <mgr>           remove it from that namespace
//	observe <label>                namespaces and the sockets of ceph-mgr and ceph-osd
//	history <label> <from> <to>    native `mgr dump <epoch>` for each epoch
//	mgrc <label>                   osd.0's MgrClient map/reset/session lines
//	teardown <label>               the terminal checks, each recorded apart
//
// Every reply replaces mgr-vip.json. A refused or failed terminal check is
// recorded in Problems; only an infrastructure error (Docker, native CLI)
// fails the control.
const (
	mgrVIPHelperImage   = "ghcr.io/jsyoo5b/ceph-testcontainers-images:extension-netem-v1@sha256:bb7ea0d86f0d2c4cb5720998eac27ce9c6f8d89bc431540c1d2cc71ac51c1c9a"
	mgrVIPPort          = 6900
	mgrVIPHelperLabel   = "ceph-msgr-go.mgr-vip-helper"
	mgrVIPReceiptFile   = "mgr-vip.json"
	mgrVIPOutputLimit   = 1 << 20
	mgrVIPHistoryLimit  = 64
	mgrVIPLogLimit      = 256 << 20
	mgrVIPClientLimit   = 4096
	mgrVIPCommandBudget = 30 * time.Second
)

var capMgrVIP = defineCapability("mgr-vip",
	"let a test move a fixture-owned IPv4 VIP between the stock MGR network namespaces through NET_ADMIN helpers and set those MGRs' public_addr",
	"+mgr-daemon-control IP_FAMILY=4", nil)

type mgrVIPScope struct {
	vip     netip.Addr
	subnet  netip.Prefix
	helpers map[string]*mgrVIPHelper
	configs map[string]*override.ConfigHandle
}

// mgrVIPHelper is the helper of one start of one MGR container.
type mgrVIPHelper struct {
	target, startedAt, iface, primary string
	ctr                               testcontainers.Container
}

type mgrVIPNamespace struct {
	Manager     string   `json:"manager"`
	ContainerID string   `json:"container_id"`
	StartedAt   string   `json:"started_at"`
	HelperID    string   `json:"helper_id"`
	Interface   string   `json:"interface"`
	Primary     string   `json:"primary"`
	HoldsVIP    bool     `json:"holds_vip"`
	Addresses   []string `json:"addresses"`
}

type mgrVIPSocket struct {
	Local  string `json:"local"`
	Remote string `json:"remote"`
}

// mgrVIPProcess is one daemon process and its IPv4 TCP sockets, read from
// /proc inside its container. Only sockets whose inode is one of the
// process's own file descriptors are kept, so a socket belongs to this
// process, not merely to its namespace. Established keeps the sockets with
// VIP:port at either end.
type mgrVIPProcess struct {
	Daemon      string         `json:"daemon"`
	ContainerID string         `json:"container_id"`
	PID         int            `json:"pid"`
	Start       string         `json:"start"`
	Listening   []string       `json:"listening"`
	Established []mgrVIPSocket `json:"established"`
}

type mgrVIPConfigEntry struct {
	Section string `json:"section"`
	Value   string `json:"value"`
}

type mgrVIPAddr struct {
	Type  string `json:"type"`
	Addr  string `json:"addr"`
	Nonce uint32 `json:"nonce"`
}

type mgrVIPMap struct {
	Epoch       uint32                   `json:"epoch"`
	Available   bool                     `json:"available"`
	ActiveName  string                   `json:"active_name"`
	ActiveGID   uint64                   `json:"active_gid"`
	ActiveAddrs []mgrVIPAddr             `json:"active_addrs"`
	Standbys    []transitionRegistration `json:"standbys"`
}

type mgrVIPClientLine struct {
	Line    int    `json:"line"`
	Time    string `json:"time"`
	Process int    `json:"process"`
	Kind    string `json:"kind"`
	Text    string `json:"text"`
}

type mgrVIPHelperState struct {
	Manager string `json:"manager"`
	ID      string `json:"id"`
}

type mgrVIPReceipt struct {
	Label      string              `json:"label"`
	Action     string              `json:"action"`
	Admitted   bool                `json:"admitted"`
	VIP        string              `json:"vip,omitempty"`
	Port       int                 `json:"port,omitempty"`
	Subnet     string              `json:"subnet,omitempty"`
	Allocated  []string            `json:"allocated,omitempty"`
	Namespaces []mgrVIPNamespace   `json:"namespaces,omitempty"`
	Config     []mgrVIPConfigEntry `json:"config"`
	Processes  []mgrVIPProcess     `json:"processes,omitempty"`
	History    []mgrVIPMap         `json:"history,omitempty"`
	MgrClient  []mgrVIPClientLine  `json:"mgr_client,omitempty"`
	Helpers    []mgrVIPHelperState `json:"helpers"`
	Problems   []string            `json:"problems"`
}

func (c *fixtureCluster) mgrVIPRequest(ctx context.Context, out string, fields []string) error {
	if len(fields) < 3 {
		return errors.New("invalid MGR VIP request")
	}
	action, args := fields[1], fields[3:]
	r := mgrVIPReceipt{Label: fields[2], Action: action, Admitted: c.profile.admits(capMgrVIP), Config: []mgrVIPConfigEntry{}, Helpers: []mgrVIPHelperState{}, Problems: []string{}}
	if r.Admitted {
		if c.mgrVIP == nil {
			c.mgrVIP = &mgrVIPScope{helpers: map[string]*mgrVIPHelper{}, configs: map[string]*override.ConfigHandle{}}
		}
		s := c.mgrVIP
		if action != "plan" && !s.vip.IsValid() {
			return errors.New("MGR VIP request before its plan")
		}
		var err error
		switch {
		case action == "plan" && len(args) == 0:
			err = c.mgrVIPPlan(ctx, &r)
		case action == "config" && len(args) == 2 && (args[1] == "set" || args[1] == "restore"):
			err = c.mgrVIPConfig(ctx, &r, args[0], args[1] == "set")
		case (action == "assign" || action == "remove") && len(args) == 1:
			err = c.mgrVIPMove(ctx, &r, args[0], action == "assign")
		case action == "observe" && len(args) == 0:
			err = c.mgrVIPObserve(ctx, &r)
		case action == "history" && len(args) == 2:
			err = c.mgrVIPHistory(ctx, &r, args[0], args[1])
		case action == "mgrc" && len(args) == 0:
			err = c.mgrVIPClientLog(ctx, &r)
		case action == "teardown" && len(args) == 0:
			r.Problems = c.finishMgrVIP(ctx, &r)
		default:
			return fmt.Errorf("invalid MGR VIP request %q", strings.Join(fields[1:], " "))
		}
		if err != nil {
			return fmt.Errorf("MGR VIP %s %s: %w", action, r.Label, err)
		}
		r.VIP, r.Port, r.Subnet = s.vip.String(), mgrVIPPort, s.subnet.String()
	}
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	temporary := filepath.Join(out, "mgr-vip.tmp")
	if err := os.WriteFile(temporary, data, 0o644); err != nil {
		return err
	}
	return os.Rename(temporary, filepath.Join(out, mgrVIPReceiptFile))
}

var _ = defineRequestControl("mgr-vip", controlAfterRanked, (*fixtureCluster).mgrVIPRequest)

var _ = collectDiagnosticFiles(mgrVIPReceiptFile)

// chooseMgrVIP returns the highest host address of the IPv4 subnet below
// its broadcast address, which Docker's sequential IPAM reaches last, and
// refuses one that an endpoint of the network already holds.
func chooseMgrVIP(subnet netip.Prefix, endpoints []netip.Addr) (netip.Addr, error) {
	subnet = subnet.Masked()
	if !subnet.Addr().Is4() || subnet.Bits() > 24 {
		return netip.Addr{}, fmt.Errorf("fixture subnet %s is not an IPv4 subnet of at least 256 addresses", subnet)
	}
	raw := subnet.Addr().As4()
	host := uint32(1)<<(32-subnet.Bits()) - 1
	value := (uint32(raw[0])<<24 | uint32(raw[1])<<16 | uint32(raw[2])<<8 | uint32(raw[3])) | host
	value -= 2 // below broadcast and below the last host address
	vip := netip.AddrFrom4([4]byte{byte(value >> 24), byte(value >> 16), byte(value >> 8), byte(value)})
	if slices.Contains(endpoints, vip) {
		return netip.Addr{}, fmt.Errorf("fixture network endpoint already holds %s", vip)
	}
	return vip, nil
}

func (c *fixtureCluster) mgrVIPNetwork(ctx context.Context) (netip.Prefix, []netip.Addr, error) {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return netip.Prefix{}, nil, err
	}
	defer func() { _ = docker.Close() }()
	name := clusterNetworkName(c.cluster)
	if name == "" {
		return netip.Prefix{}, nil, errors.New("fixture network is unknown")
	}
	inspected, err := docker.NetworkInspect(ctx, name, client.NetworkInspectOptions{})
	if err != nil {
		return netip.Prefix{}, nil, err
	}
	var subnet netip.Prefix
	for _, config := range inspected.Network.IPAM.Config {
		if config.Subnet.Addr().Is4() {
			if subnet.IsValid() {
				return netip.Prefix{}, nil, errors.New("fixture network has two IPv4 subnets")
			}
			subnet = config.Subnet
		}
	}
	if !subnet.IsValid() {
		return netip.Prefix{}, nil, errors.New("fixture network has no IPv4 subnet")
	}
	var endpoints []netip.Addr
	for _, endpoint := range inspected.Network.Containers {
		if endpoint.IPv4Address.IsValid() {
			endpoints = append(endpoints, endpoint.IPv4Address.Addr())
		}
	}
	return subnet, endpoints, nil
}

func (c *fixtureCluster) mgrVIPPlan(ctx context.Context, r *mgrVIPReceipt) error {
	s := c.mgrVIP
	subnet, endpoints, err := c.mgrVIPNetwork(ctx)
	if err != nil {
		return err
	}
	if !s.vip.IsValid() {
		vip, err := chooseMgrVIP(subnet, endpoints)
		if err != nil {
			return err
		}
		s.vip, s.subnet = vip, subnet.Masked()
	}
	for _, endpoint := range endpoints {
		if endpoint == s.vip {
			r.Allocated = append(r.Allocated, endpoint.String())
		}
	}
	return nil
}

func mgrVIPManagerName(name string) bool { return name == "a" || name == "b" }

func (c *fixtureCluster) mgrVIPConfig(ctx context.Context, r *mgrVIPReceipt, name string, set bool) error {
	s := c.mgrVIP
	if !mgrVIPManagerName(name) {
		return fmt.Errorf("unknown MGR %q", name)
	}
	if set {
		if s.configs[name] != nil {
			return fmt.Errorf("mgr.%s public_addr is already overridden", name)
		}
		call, cancel := context.WithTimeout(ctx, mgrVIPCommandBudget)
		handle, err := override.SetConfig(call, c.cluster, ceph.ConfigSetting{Section: "mgr." + name, Name: "public_addr", Value: netip.AddrPortFrom(s.vip, mgrVIPPort).String()})
		cancel()
		// A refused call's handle owns nothing and restores as a no-op; an
		// uncertain one must be restored, so every handle is kept.
		if handle != nil {
			s.configs[name] = handle
		}
		if err != nil {
			return err
		}
	} else if handle := s.configs[name]; handle != nil {
		call, cancel := context.WithTimeout(ctx, mgrVIPCommandBudget)
		err := handle.Restore(call)
		cancel()
		if err != nil {
			return err
		}
		delete(s.configs, name)
	}
	entries, err := c.mgrVIPConfigEntries(ctx)
	r.Config = entries
	return err
}

// mgrVIPConfigEntries returns the stored public_addr entries of MGR
// sections in the central configuration database; only those fields of
// `config dump` are kept.
func (c *fixtureCluster) mgrVIPConfigEntries(ctx context.Context) ([]mgrVIPConfigEntry, error) {
	call, cancel := context.WithTimeout(ctx, mgrVIPCommandBudget)
	data, err := c.cluster.Ceph(call, "config", "dump", "--format", "json")
	cancel()
	if err != nil {
		return nil, err
	}
	return mgrVIPPublicAddrEntries(data)
}

func mgrVIPPublicAddrEntries(data []byte) ([]mgrVIPConfigEntry, error) {
	var dump []struct {
		Section string `json:"section"`
		Name    string `json:"name"`
		Value   string `json:"value"`
	}
	if err := json.Unmarshal(data, &dump); err != nil {
		return nil, fmt.Errorf("native config dump: %w", err)
	}
	entries := []mgrVIPConfigEntry{}
	for _, entry := range dump {
		if entry.Name == "public_addr" && (entry.Section == "mgr" || strings.HasPrefix(entry.Section, "mgr.")) {
			entries = append(entries, mgrVIPConfigEntry{entry.Section, entry.Value})
		}
	}
	return entries, nil
}

// mgrVIPHelperFor returns the helper of the current start of the MGR
// container, replacing one of an earlier start.
func (c *fixtureCluster) mgrVIPHelperFor(ctx context.Context, name string) (*mgrVIPHelper, error) {
	s := c.mgrVIP
	daemon, err := c.daemon(ctx, "mgr", name)
	if err != nil {
		return nil, err
	}
	inspected, err := daemon.Inspect(ctx)
	if err != nil {
		return nil, err
	}
	if inspected.State == nil || !inspected.State.Running || inspected.NetworkSettings == nil {
		return nil, fmt.Errorf("mgr.%s container is not running", name)
	}
	endpoint := inspected.NetworkSettings.Networks[clusterNetworkName(c.cluster)]
	if endpoint == nil || !endpoint.IPAddress.Is4() {
		return nil, fmt.Errorf("mgr.%s has no IPv4 fixture endpoint", name)
	}
	id, started := daemon.GetContainerID(), inspected.State.StartedAt
	if h := s.helpers[name]; h != nil {
		if h.target == id && h.startedAt == started {
			return h, nil
		}
		if err := h.ctr.Terminate(ctx); err != nil {
			return nil, fmt.Errorf("remove the helper of an earlier mgr.%s start: %w", name, err)
		}
		delete(s.helpers, name)
	}
	ctr, err := testcontainers.Run(ctx, mgrVIPHelperImage,
		ceph.WithIdleEntrypoint(),
		testcontainers.WithLabels(map[string]string{mgrVIPHelperLabel: "mgr." + name}),
		testcontainers.WithConfigModifier(func(config *container.Config) { config.User = "0:0" }),
		testcontainers.WithHostConfigModifier(func(host *container.HostConfig) {
			host.NetworkMode = container.NetworkMode("container:" + id)
			host.CapDrop = []string{"ALL"}
			host.CapAdd = []string{"NET_ADMIN"}
		}))
	if ctr == nil {
		return nil, fmt.Errorf("start the mgr.%s VIP helper: %w", name, err)
	}
	h := &mgrVIPHelper{target: id, startedAt: started, primary: endpoint.IPAddress.String(), ctr: ctr}
	s.helpers[name] = h
	if err != nil {
		return nil, fmt.Errorf("start the mgr.%s VIP helper: %w", name, err)
	}
	addresses, err := mgrVIPExec(ctx, ctr, "ip", "-o", "-4", "addr", "show")
	if err != nil {
		return nil, err
	}
	for _, a := range parseMgrVIPAddresses(addresses) {
		if a.addr.Addr() == endpoint.IPAddress {
			h.iface = a.iface
		}
	}
	if h.iface == "" {
		return nil, fmt.Errorf("mgr.%s namespace has no interface with %s", name, endpoint.IPAddress)
	}
	return h, nil
}

type mgrVIPInterfaceAddr struct {
	iface string
	addr  netip.Prefix
}

// parseMgrVIPAddresses reads `ip -o -4 addr show`: "<index>: <iface>
// inet <addr>/<bits> ...".
func parseMgrVIPAddresses(out string) []mgrVIPInterfaceAddr {
	var addrs []mgrVIPInterfaceAddr
	for line := range strings.Lines(out) {
		f := strings.Fields(line)
		if len(f) < 4 || f[2] != "inet" {
			continue
		}
		if p, err := netip.ParsePrefix(f[3]); err == nil {
			addrs = append(addrs, mgrVIPInterfaceAddr{strings.TrimSuffix(f[1], ":"), p})
		}
	}
	return addrs
}

func mgrVIPExec(ctx context.Context, ctr testcontainers.Container, cmd ...string) (string, error) {
	call, cancel := context.WithTimeout(ctx, mgrVIPCommandBudget)
	defer cancel()
	code, stream, err := ctr.Exec(call, cmd, tcexec.Multiplexed())
	var data []byte
	if err == nil && stream != nil {
		data, err = io.ReadAll(io.LimitReader(stream, mgrVIPOutputLimit+1))
	}
	if err != nil {
		return "", fmt.Errorf("%s: %w", cmd[0], err)
	}
	if len(data) > mgrVIPOutputLimit {
		return "", fmt.Errorf("%s output exceeds its bound", cmd[0])
	}
	if code != 0 {
		return "", fmt.Errorf("%s exited %d: %s", strings.Join(cmd, " "), code, strings.TrimSpace(string(data)))
	}
	return string(data), nil
}

func (c *fixtureCluster) mgrVIPMove(ctx context.Context, r *mgrVIPReceipt, name string, assign bool) error {
	if !mgrVIPManagerName(name) {
		return fmt.Errorf("unknown MGR %q", name)
	}
	h, err := c.mgrVIPHelperFor(ctx, name)
	if err != nil {
		return err
	}
	ns, err := c.mgrVIPNamespace(ctx, name, h)
	if err != nil {
		return err
	}
	vip := netip.PrefixFrom(c.mgrVIP.vip, 32).String()
	switch {
	case assign && !ns.HoldsVIP:
		_, err = mgrVIPExec(ctx, h.ctr, "ip", "addr", "add", vip, "dev", h.iface)
	case !assign && ns.HoldsVIP:
		_, err = mgrVIPExec(ctx, h.ctr, "ip", "addr", "del", vip, "dev", h.iface)
	}
	if err != nil {
		return err
	}
	r.Namespaces, err = c.mgrVIPNamespaces(ctx)
	return err
}

func (c *fixtureCluster) mgrVIPNamespace(ctx context.Context, name string, h *mgrVIPHelper) (mgrVIPNamespace, error) {
	out, err := mgrVIPExec(ctx, h.ctr, "ip", "-o", "-4", "addr", "show")
	if err != nil {
		return mgrVIPNamespace{}, err
	}
	ns := mgrVIPNamespace{Manager: name, ContainerID: h.target, StartedAt: h.startedAt, HelperID: h.ctr.GetContainerID(), Interface: h.iface, Primary: h.primary, Addresses: []string{}}
	for _, a := range parseMgrVIPAddresses(out) {
		ns.Addresses = append(ns.Addresses, a.iface+" "+a.addr.String())
		ns.HoldsVIP = ns.HoldsVIP || a.addr.Addr() == c.mgrVIP.vip
	}
	return ns, nil
}

// mgrVIPNamespaces reads both MGR namespaces, each through the helper of
// its container's current start.
func (c *fixtureCluster) mgrVIPNamespaces(ctx context.Context) ([]mgrVIPNamespace, error) {
	var all []mgrVIPNamespace
	for _, name := range []string{"a", "b"} {
		h, err := c.mgrVIPHelperFor(ctx, name)
		if err != nil {
			return nil, err
		}
		ns, err := c.mgrVIPNamespace(ctx, name, h)
		if err != nil {
			return nil, err
		}
		all = append(all, ns)
	}
	return all, nil
}

// mgrVIPProcessScript prints, for every process whose comm is $1, its PID
// and start time, its socket inodes, and its namespace's /proc/net/tcp.
const mgrVIPProcessScript = `for d in /proc/[0-9]*; do
  [ "$(cat "$d/comm" 2>/dev/null)" = "$1" ] || continue
  p=${d#/proc/}
  echo "pid $p $(cut -d' ' -f22 "$d/stat")"
  for f in "$d"/fd/*; do l=$(readlink "$f" 2>/dev/null) && case "$l" in socket:*) echo "fd $p $l";; esac; done
  sed "s/^/tcp $p /" "$d/net/tcp"
done`

// parseMgrVIPProcesses reads mgrVIPProcessScript's output. Established keeps
// the sockets of the process with vip:port at either end.
func parseMgrVIPProcesses(daemon, containerID, out string, vip netip.AddrPort) ([]mgrVIPProcess, error) {
	var processes []*mgrVIPProcess
	byPID := map[string]*mgrVIPProcess{}
	owned := map[string]map[string]bool{}
	for line := range strings.Lines(out) {
		f := strings.Fields(line)
		if len(f) < 3 {
			continue
		}
		switch f[0] {
		case "pid":
			pid, err := strconv.Atoi(f[1])
			if err != nil || len(f) != 3 {
				return nil, fmt.Errorf("invalid process line %q", line)
			}
			p := &mgrVIPProcess{Daemon: daemon, ContainerID: containerID, PID: pid, Start: f[2], Listening: []string{}, Established: []mgrVIPSocket{}}
			processes = append(processes, p)
			byPID[f[1]] = p
			owned[f[1]] = map[string]bool{}
		case "fd":
			if inode, ok := strings.CutPrefix(f[2], "socket:["); ok && owned[f[1]] != nil {
				owned[f[1]][strings.TrimSuffix(inode, "]")] = true
			}
		case "tcp":
			p := byPID[f[1]]
			// tcp <pid> <sl> <local> <remote> <st> <tx:rx> <tr:when> <retrnsmt> <uid> <timeout> <inode>
			if p == nil || len(f) < 12 || f[2] == "sl" {
				continue
			}
			if !owned[f[1]][f[11]] {
				continue
			}
			local, err := parseMgrVIPTCPAddr(f[3])
			if err != nil {
				return nil, err
			}
			remote, err := parseMgrVIPTCPAddr(f[4])
			if err != nil {
				return nil, err
			}
			switch f[5] {
			case "0A":
				p.Listening = append(p.Listening, local.String())
			case "01":
				if local == vip || remote == vip {
					p.Established = append(p.Established, mgrVIPSocket{local.String(), remote.String()})
				}
			}
		}
	}
	result := make([]mgrVIPProcess, 0, len(processes))
	for _, p := range processes {
		slices.Sort(p.Listening)
		result = append(result, *p)
	}
	return result, nil
}

// parseMgrVIPTCPAddr reads a /proc/net/tcp IPv4 endpoint: the address as
// eight hex digits in host byte order (little-endian on every platform this
// fixture runs on) and the port as four hex digits.
func parseMgrVIPTCPAddr(field string) (netip.AddrPort, error) {
	host, port, ok := strings.Cut(field, ":")
	raw, err := hex.DecodeString(host)
	if !ok || err != nil || len(raw) != 4 || len(port) != 4 {
		return netip.AddrPort{}, fmt.Errorf("invalid /proc/net/tcp endpoint %q", field)
	}
	n, err := strconv.ParseUint(port, 16, 16)
	if err != nil {
		return netip.AddrPort{}, fmt.Errorf("invalid /proc/net/tcp port %q", field)
	}
	return netip.AddrPortFrom(netip.AddrFrom4([4]byte{raw[3], raw[2], raw[1], raw[0]}), uint16(n)), nil
}

func (c *fixtureCluster) mgrVIPObserve(ctx context.Context, r *mgrVIPReceipt) error {
	var err error
	if r.Namespaces, err = c.mgrVIPNamespaces(ctx); err != nil {
		return err
	}
	target := netip.AddrPortFrom(c.mgrVIP.vip, mgrVIPPort)
	for _, d := range []struct{ kind, name, comm string }{{"mgr", "a", "ceph-mgr"}, {"mgr", "b", "ceph-mgr"}, {"osd", "0", "ceph-osd"}} {
		daemon, err := c.daemon(ctx, d.kind, d.name)
		if err != nil {
			return err
		}
		out, err := mgrVIPExec(ctx, daemon, "sh", "-c", mgrVIPProcessScript, "sh", d.comm)
		if err != nil {
			return err
		}
		processes, err := parseMgrVIPProcesses(d.kind+"."+d.name, daemon.GetContainerID(), out, target)
		if err != nil {
			return err
		}
		r.Processes = append(r.Processes, processes...)
	}
	r.Config, err = c.mgrVIPConfigEntries(ctx)
	return err
}

func (c *fixtureCluster) mgrVIPHistory(ctx context.Context, r *mgrVIPReceipt, fromText, toText string) error {
	from, err1 := strconv.ParseUint(fromText, 10, 32)
	to, err2 := strconv.ParseUint(toText, 10, 32)
	if err1 != nil || err2 != nil || from == 0 || to < from || to-from >= mgrVIPHistoryLimit {
		return fmt.Errorf("invalid MgrMap epoch range %s..%s", fromText, toText)
	}
	for epoch := from; epoch <= to; epoch++ {
		call, cancel := context.WithTimeout(ctx, nativeManagerMapTimeout)
		data, err := c.cluster.Ceph(call, "mgr", "dump", strconv.FormatUint(epoch, 10), "--format", "json")
		cancel()
		if err != nil {
			return fmt.Errorf("native mgr dump %d: %w", epoch, err)
		}
		m, err := parseMgrVIPMap(data)
		if err != nil {
			return err
		}
		if uint64(m.Epoch) != epoch {
			return fmt.Errorf("native mgr dump %d returned epoch %d", epoch, m.Epoch)
		}
		r.History = append(r.History, m)
	}
	return nil
}

func parseMgrVIPMap(data []byte) (mgrVIPMap, error) {
	var native struct {
		Epoch       uint32 `json:"epoch"`
		Available   bool   `json:"available"`
		ActiveName  string `json:"active_name"`
		ActiveGID   uint64 `json:"active_gid"`
		ActiveAddrs struct {
			Addrvec []mgrVIPAddr `json:"addrvec"`
		} `json:"active_addrs"`
		Standbys []transitionRegistration `json:"standbys"`
	}
	if err := json.Unmarshal(data, &native); err != nil || native.Epoch == 0 {
		return mgrVIPMap{}, errors.New("native mgr dump is not a MgrMap")
	}
	m := mgrVIPMap{Epoch: native.Epoch, Available: native.Available, ActiveName: native.ActiveName, ActiveGID: native.ActiveGID, ActiveAddrs: native.ActiveAddrs.Addrvec, Standbys: native.Standbys}
	if m.ActiveAddrs == nil {
		m.ActiveAddrs = []mgrVIPAddr{}
	}
	if m.Standbys == nil {
		m.Standbys = []transitionRegistration{}
	}
	return m, nil
}

// mgrVIPClientKinds are the MgrClient lines of pinned
// ceph/ceph/blob/v20.2.4/src/mgr/MgrClient.cc (dout_prefix "mgrc
// <function> ") the test orders: a delivered map, the map's active vector,
// a reset of the current session, a new session, and a deferred connect.
var mgrVIPClientKinds = []struct{ kind, marker string }{
	{"map", "mgrc handle_mgr_map Got map version "},
	{"active", "mgrc handle_mgr_map Active mgr is now "},
	{"reset", "mgrc ms_handle_reset con "},
	{"session", "mgrc reconnect Starting new session with "},
	{"retry_wait", "mgrc reconnect waiting to retry connect until "},
}

// parseMgrVIPClientLog keeps osd.0's MgrClient lines in log order, with
// their timestamps and the daemon process (start banners seen so far).
func parseMgrVIPClientLog(data []byte) ([]mgrVIPClientLine, error) {
	lines := []mgrVIPClientLine{}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	process, number := 0, 0
	for scanner.Scan() {
		number++
		line := scanner.Text()
		if handshakeBanner.MatchString(line) {
			process++
			continue
		}
		for _, k := range mgrVIPClientKinds {
			i := strings.Index(line, k.marker)
			if i < 0 {
				continue
			}
			stamp := handshakeStamp.FindStringSubmatch(line)
			if stamp == nil {
				return nil, fmt.Errorf("MgrClient line %d has no timestamp", number)
			}
			if len(lines) == mgrVIPClientLimit {
				return nil, errors.New("osd.0 log has more MgrClient lines than its bound")
			}
			lines = append(lines, mgrVIPClientLine{Line: number, Time: stamp[1], Process: process, Kind: k.kind, Text: strings.TrimSpace(line[i+len(k.marker):])})
			break
		}
	}
	return lines, scanner.Err()
}

func (c *fixtureCluster) mgrVIPClientLog(ctx context.Context, r *mgrVIPReceipt) error {
	daemon, err := c.daemon(ctx, "osd", "0")
	if err != nil {
		return err
	}
	call, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	data, err := readCompleteContainerLog(call, daemon.Logs, mgrVIPLogLimit)
	if err != nil {
		return err
	}
	r.MgrClient, err = parseMgrVIPClientLog(data)
	return err
}

// finishMgrVIP runs the terminal checks in order and records each failure
// apart: every public_addr override is restored and no MGR public_addr entry
// remains; the VIP is removed from every namespace a helper still joins and
// is then absent from both; every helper is removed and Docker lists none.
// The cluster's own teardown follows in Terminate.
func (c *fixtureCluster) finishMgrVIP(ctx context.Context, r *mgrVIPReceipt) []string {
	s := c.mgrVIP
	problems := []string{}
	if s == nil {
		return problems
	}
	for _, name := range slices.Sorted(mapsKeys(s.configs)) {
		call, cancel := context.WithTimeout(ctx, mgrVIPCommandBudget)
		err := s.configs[name].Restore(call)
		cancel()
		if err != nil {
			problems = append(problems, fmt.Sprintf("restore mgr.%s public_addr: %v", name, err))
			continue
		}
		delete(s.configs, name)
	}
	if entries, err := c.mgrVIPConfigEntries(ctx); err != nil {
		problems = append(problems, "read the MGR public_addr entries: "+err.Error())
	} else {
		r.Config = entries
		if len(entries) != 0 {
			problems = append(problems, fmt.Sprintf("MGR public_addr entries remain: %v", entries))
		}
	}
	if s.vip.IsValid() {
		for _, name := range []string{"a", "b"} {
			h := s.helpers[name]
			if h == nil {
				continue
			}
			ns, err := c.mgrVIPNamespace(ctx, name, h)
			if err == nil && ns.HoldsVIP {
				_, err = mgrVIPExec(ctx, h.ctr, "ip", "addr", "del", netip.PrefixFrom(s.vip, 32).String(), "dev", h.iface)
			}
			if err == nil {
				ns, err = c.mgrVIPNamespace(ctx, name, h)
			}
			if err != nil {
				problems = append(problems, fmt.Sprintf("remove the VIP from mgr.%s: %v", name, err))
				continue
			}
			r.Namespaces = append(r.Namespaces, ns)
			if ns.HoldsVIP {
				problems = append(problems, fmt.Sprintf("mgr.%s still holds the VIP", name))
			}
		}
	}
	for _, name := range slices.Sorted(mapsKeys(s.helpers)) {
		if err := s.helpers[name].ctr.Terminate(ctx); err != nil {
			problems = append(problems, fmt.Sprintf("remove the mgr.%s helper: %v", name, err))
			continue
		}
		delete(s.helpers, name)
	}
	remaining, err := mgrVIPHelperContainers(ctx)
	if err != nil {
		problems = append(problems, "list the VIP helpers: "+err.Error())
	}
	r.Helpers = remaining
	if len(remaining) != 0 {
		problems = append(problems, fmt.Sprintf("%d VIP helper containers remain", len(remaining)))
	}
	return problems
}

func mapsKeys[V any](m map[string]V) func(func(string) bool) {
	return func(yield func(string) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	}
}

// mgrVIPHelperContainers lists, running or not, the containers that carry
// this control's helper label.
func mgrVIPHelperContainers(ctx context.Context) ([]mgrVIPHelperState, error) {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = docker.Close() }()
	listed, err := docker.ContainerList(ctx, client.ContainerListOptions{All: true, Filters: client.Filters{}.Add("label", mgrVIPHelperLabel)})
	if err != nil {
		return nil, err
	}
	states := []mgrVIPHelperState{}
	for _, item := range listed.Items {
		states = append(states, mgrVIPHelperState{Manager: item.Labels[mgrVIPHelperLabel], ID: item.ID})
	}
	return states, nil
}

// terminateMgrVIP is the fixture's fallback when the test did not finish
// its own teardown.
func (c *fixtureCluster) terminateMgrVIP(ctx context.Context) error {
	if c.mgrVIP == nil {
		return nil
	}
	var r mgrVIPReceipt
	if problems := c.finishMgrVIP(ctx, &r); len(problems) != 0 {
		return fmt.Errorf("MGR VIP teardown: %s", strings.Join(problems, "; "))
	}
	return nil
}
