package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// rolePoolSetup releases pools, CRUSH rules and the OSD identity in reverse order.
type rolePoolSetup struct {
	t        *testing.T
	admin    *control.Client
	cleanups []func(context.Context) error
}

func (s *rolePoolSetup) cleanup() {
	s.t.Helper()
	// Independent defers also run when a later cleanup calls FailNow.
	for _, step := range s.cleanups {
		defer func() {
			ctx, stop := context.WithTimeout(context.Background(), 90*time.Second)
			defer stop()
			if err := step(ctx); err != nil {
				s.t.Error("replica cleanup", err)
			}
		}()
	}
}

func (s *rolePoolSetup) mon(ctx context.Context, command map[string]any) error {
	encoded, err := json.Marshal(command)
	if err != nil {
		return err
	}
	result, err := s.admin.MonCommand(ctx, ceph.Command{JSON: encoded})
	if err == nil && result.Code != 0 {
		err = fmt.Errorf("code %d %q", result.Code, result.Message)
	}
	if err != nil {
		return fmt.Errorf("%v: %w", command["prefix"], err)
	}
	return nil
}

func (s *rolePoolSetup) createIdentity(ctx context.Context, base control.Options) (int, string, string, ceph.Key) {
	t, admin := s.t, s.admin
	t.Helper()
	uuid := randomUUID(t)
	var created struct {
		ID int `json:"osdid"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd new", "uuid": uuid, "format": "json"}), &created); err != nil || created.ID <= 0 {
		t.Fatal("osd new", err, created)
	}
	id := created.ID
	entity := "osd." + strconv.Itoa(id)
	t.Logf("created %s with UUID %s", entity, uuid)
	s.cleanups = append(s.cleanups, func(ctx context.Context) error {
		if e, ok := osdRoleDump(t, ctx, admin).osd(id); ok && e.Up == 1 {
			if err := s.mon(ctx, map[string]any{"prefix": "osd down", "ids": []string{strconv.Itoa(id)}}); err != nil {
				return err
			}
		}
		if err := s.mon(ctx, map[string]any{"prefix": "osd purge-actual", "id": id, "yes_i_really_mean_it": true}); err != nil {
			return err
		}
		if _, ok := osdRoleDump(t, ctx, admin).osd(id); ok {
			return fmt.Errorf("%s is still in the native map after purge", entity)
		}
		return nil
	})
	key, err := testcluster.CreateKey(ctx, admin, base.ConnectionMode, entity, "mon", "allow profile osd", "mgr", "allow profile osd", "osd", "allow *")
	if err != nil {
		t.Fatal("OSD credential", err)
	}

	return id, entity, uuid, key
}

func (s *rolePoolSetup) installRule(ctx context.Context, id int, entity, rule, root string, weight json.RawMessage) {
	t, admin := s.t, s.admin
	t.Helper()
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush add", "id": id, "weight": weight, "args": []string{"root=" + root}})
	s.cleanups = append(s.cleanups, func(ctx context.Context) error {
		return s.mon(ctx, map[string]any{"prefix": "osd crush remove", "name": entity})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush rule create-replicated", "name": rule, "root": root, "type": "osd"})
	s.cleanups = append(s.cleanups, func(ctx context.Context) error {
		return s.mon(ctx, map[string]any{"prefix": "osd crush rule rm", "name": rule})
	})
}

func (s *rolePoolSetup) createPool(ctx context.Context, pool, rule string, pgNum int) int64 {
	t, admin := s.t, s.admin
	t.Helper()
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool create", "pool": pool, "pg_num": pgNum, "pgp_num": 1, "pool_type": "replicated",
		"rule": rule, "size": 2, "autoscale_mode": "off"})
	deleteConfig := osdRoleConfig(t, ctx, admin, "mon", "mon_allow_pool_delete", "true")
	s.cleanups = append(s.cleanups, func(context.Context) error { deleteConfig(); return nil })
	s.cleanups = append(s.cleanups, func(ctx context.Context) error {
		return s.mon(ctx, map[string]any{"prefix": "osd pool rm", "pool": pool, "pool2": pool, "yes_i_really_really_mean_it": true})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool application enable", "pool": pool, "app": "rados"})

	return s.poolID(ctx, pool)
}

func (s *rolePoolSetup) poolID(ctx context.Context, pool string) int64 {
	t, admin := s.t, s.admin
	t.Helper()
	var pools []struct {
		ID   int64  `json:"pool_id"`
		Name string `json:"pool_name"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool ls", "detail": "detail", "format": "json"}), &pools); err != nil {
		t.Fatal("osd pool ls", err)
	}
	poolID := int64(-1)
	for _, p := range pools {
		if p.Name == pool {
			poolID = p.ID
		}
	}
	if poolID < 0 {
		t.Fatal("pool", pool, "not listed")
	}
	return poolID
}

func (s *rolePoolSetup) createErasurePool(ctx context.Context, ecPool string, profile []string) int64 {
	t, admin := s.t, s.admin
	t.Helper()
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd erasure-code-profile set", "name": ecPool, "profile": profile})
	s.cleanups = append(s.cleanups, func(ctx context.Context) error {
		return s.mon(ctx, map[string]any{"prefix": "osd erasure-code-profile rm", "name": ecPool})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush rule create-erasure", "name": ecPool, "profile": ecPool})
	s.cleanups = append(s.cleanups, func(ctx context.Context) error {
		return s.mon(ctx, map[string]any{"prefix": "osd crush rule rm", "name": ecPool})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool create", "pool": ecPool, "pool_type": "erasure", "erasure_code_profile": ecPool, "rule": ecPool, "pg_num": 1, "pgp_num": 1, "autoscale_mode": "off"})
	s.cleanups = append(s.cleanups, func(ctx context.Context) error {
		return s.mon(ctx, map[string]any{"prefix": "osd pool rm", "pool": ecPool, "pool2": ecPool, "yes_i_really_really_mean_it": true})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool application enable", "pool": ecPool, "app": "rados"})
	return s.poolID(ctx, ecPool)
}
