package testcluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// newKeyLimit bounds how long one MON may refuse a key that the cluster has
// committed.
const newKeyLimit = 10 * time.Second

// MonCommander runs MON commands as an administrator of the fixture.
type MonCommander interface {
	MonCommand(context.Context, ceph.Command) (ceph.Result, error)
}

// CreateKey runs `auth get-or-create` for entity with caps, alternating
// service and capability, and returns the key once WaitKey has seen every MON
// accept it. The caller removes the entity after use. CreateKey removes it
// itself if it fails after the command.
func CreateKey(ctx context.Context, admin MonCommander, mode messenger.ConnectionMode, entity string, caps ...string) (ceph.Key, error) {
	return createKey(ctx, admin, mode, entity, caps, newKeyLimit)
}

func createKey(ctx context.Context, admin MonCommander, mode messenger.ConnectionMode, entity string, caps []string, limit time.Duration) (_ ceph.Key, err error) {
	var created []struct {
		Entity string `json:"entity"`
		Key    string `json:"key"`
	}
	if err := monJSON(ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": entity, "caps": caps, "format": "json"}, &created); err != nil {
		return ceph.Key{}, err
	}
	defer func() {
		if err != nil {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer stop()
			err = errors.Join(err, monJSON(cleanup, admin, map[string]any{"prefix": "auth rm", "entity": entity}, nil))
		}
	}()
	if len(created) != 1 || created[0].Entity != entity {
		return ceph.Key{}, fmt.Errorf("auth get-or-create did not return exactly the key of %s", entity)
	}
	key, err := ceph.ParseKey(created[0].Key)
	if err != nil {
		return ceph.Key{}, err
	}
	return key, waitKey(ctx, admin, mode, entity, key, limit)
}

// WaitKey authenticates as entity with key at each MON of the MonMap until all
// have accepted it. The reply to the command that sets a key does not prove
// that: up to Tentacle v20.2.6 a MON sends the reply before its own key server
// has the key (PaxosService::refresh in
// ceph/ceph/blob/v20.2.6/src/mon/PaxosService.cc), and on every release the
// other MONs apply the commit later than the leader.
//
// Only an explicit refusal with -EACCES is repeated, for a few seconds per MON.
// A MON answers a wrong key the same way, so a key that stays refused is an
// error. Any other failure ends the wait at once. Each attempt stops when the
// MON has accepted the key, before it would open a session for entity.
func WaitKey(ctx context.Context, admin MonCommander, mode messenger.ConnectionMode, entity string, key ceph.Key) error {
	return waitKey(ctx, admin, mode, entity, key, newKeyLimit)
}

func waitKey(ctx context.Context, admin MonCommander, mode messenger.ConnectionMode, entity string, key ceph.Key, limit time.Duration) error {
	monitors, err := monitorAddresses(ctx, admin)
	if err != nil {
		return err
	}
	for name, address := range monitors {
		deadline := time.Now().Add(limit)
		for {
			err := authenticate(ctx, address, mode, entity, key)
			if err == nil {
				break
			}
			var refusal *ceph.AuthenticationError
			if !errors.As(err, &refusal) || refusal.Method != ceph.AuthMethodCephX || refusal.Code != cephx.CodeEACCES {
				return fmt.Errorf("authenticate %s at mon.%s: %w", entity, name, err)
			}
			if !time.Now().Before(deadline) {
				return fmt.Errorf("mon.%s still refuses the key of %s after %s: %w", name, entity, limit, err)
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("mon.%s refuses the key of %s: %w: %w", name, entity, ctx.Err(), err)
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	return nil
}

// monitorAddresses returns the msgr2 address of every MON by name.
func monitorAddresses(ctx context.Context, admin MonCommander) (map[string]ceph.Address, error) {
	var monMap struct {
		Mons []struct {
			Name  string `json:"name"`
			Addrs struct {
				Addrvec []struct {
					Type  string `json:"type"`
					Addr  string `json:"addr"`
					Nonce uint32 `json:"nonce"`
				} `json:"addrvec"`
			} `json:"public_addrs"`
		} `json:"mons"`
	}
	if err := monJSON(ctx, admin, map[string]any{"prefix": "mon dump", "format": "json"}, &monMap); err != nil {
		return nil, err
	}
	addresses := make(map[string]ceph.Address, len(monMap.Mons))
	for _, member := range monMap.Mons {
		for _, a := range member.Addrs.Addrvec {
			if a.Type != "v2" {
				continue
			}
			endpoint, err := netip.ParseAddrPort(a.Addr)
			if err != nil {
				return nil, err
			}
			addresses[member.Name] = ceph.Address{Type: 2, Nonce: a.Nonce, Endpoint: endpoint}
			break
		}
	}
	if len(addresses) == 0 || len(addresses) != len(monMap.Mons) {
		return nil, fmt.Errorf("%d of %d MONs in the MonMap have a msgr2 address", len(addresses), len(monMap.Mons))
	}
	return addresses, nil
}

var errKeyAccepted = errors.New("the MON accepted the key")

// keyProbe ends the handshake once the MON has proved that it accepted the key.
type keyProbe struct{ policy.MonAuth }

func (p keyProbe) Done(id uint64, payload []byte, requireSecret bool) (messenger.SessionKey, []byte, error) {
	if _, _, err := p.MonAuth.Done(id, payload, requireSecret); err != nil {
		return nil, nil, err
	}
	return nil, nil, errKeyAccepted
}

func authenticate(ctx context.Context, address ceph.Address, mode messenger.ConnectionMode, entity string, key ceph.Key) error {
	var client *cephx.Client
	var err error
	secret := cephx.FromKey(key)
	switch kind, _, _ := strings.Cut(entity, "."); kind {
	case "mgr":
		client, err = cephx.NewMgrDaemon(entity, secret)
	case "mds":
		client, err = cephx.NewMDSDaemon(entity, secret)
	case "osd":
		client, err = cephx.NewOSDDaemon(entity, secret)
	default:
		client, err = cephx.NewClient(entity, secret, 0)
	}
	if err != nil {
		return err
	}
	conn, err := Dialer()(ctx, "tcp", address.Endpoint.String())
	if err != nil {
		return err
	}
	transport, err := policy.Handshake(ctx, conn, policy.DialOptions{Target: address, Role: uint8(ceph.EntityTypeMon),
		Auth: keyProbe{policy.MonAuth{Client: client}}, Mode: connect.Mode(mode), Limit: 1 << 20, Timeout: 10 * time.Second})
	if errors.Is(err, errKeyAccepted) {
		return nil
	}
	if err == nil {
		_ = transport.Conn.Close()
		err = errors.New("handshake went on after authentication")
	}
	return err
}

// monJSON runs one command and decodes its output into out unless out is nil.
func monJSON(ctx context.Context, admin MonCommander, command map[string]any, out any) error {
	encoded, err := json.Marshal(command)
	if err != nil {
		return err
	}
	result, err := admin.MonCommand(ctx, ceph.Command{JSON: encoded})
	if err != nil || result.Code != 0 {
		return fmt.Errorf("%v: code %d %q: %w", command["prefix"], result.Code, result.Message, err)
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(result.Data, out); err != nil {
		return fmt.Errorf("%v output: %w", command["prefix"], err)
	}
	return nil
}
