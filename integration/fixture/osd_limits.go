package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
)

// osdLimit is one selected OSD-section option and the value a scope sets on
// every owned OSD.
type osdLimit struct{ Name, Value string }

// xattrLimitSettings are the xattr server limits of TestCephOSDXattrServerLimits.
var xattrLimitSettings = []osdLimit{{"osd_max_attr_size", "32"}, {"osd_max_attr_name_len", "32"}}

// omapLimitSettings are the OMAP page caps of TestCephOSDOmapServerCaps: at most
// three entries, and no further entry once a page holds 32 bytes
// (src/osd/PrimaryLogPG.cc OMAPGETKEYS and OMAPGETVALS at v20.2.4). Both are
// legacy options the OSD reads on every request.
var omapLimitSettings = []osdLimit{{"osd_max_omap_entries_per_request", "3"}, {"osd_max_omap_bytes_per_request", "32"}}

type osdLimitRestorer interface{ Restore(context.Context) error }
type osdLimitsBackend struct {
	limits        []osdLimit
	ids           []int
	owned         map[string]string
	configuration func(context.Context) ([]ceph.ConfigEntry, error)
	temporary     func(context.Context, ceph.ConfigSetting) (osdLimitRestorer, error)
	get           func(context.Context, string, string) ([]byte, error)
}

type osdLimitsReceipt struct {
	Schema   int                          `json:"schema_version"`
	Owned    map[string]string            `json:"owned_osds"`
	Section  string                       `json:"section"`
	Prior    map[string]*ceph.ConfigEntry `json:"prior_entries"`
	Before   map[string]map[string]string `json:"effective_before"`
	Applied  map[string]map[string]string `json:"effective_applied"`
	Restored map[string]map[string]string `json:"effective_restored"`
}

// Only selected non-secret keys are retained. Public override.SetConfig owns the
// exact entry/absence restoration and refuses conflicting outside edits.
type osdLimitsScope struct {
	backend  osdLimitsBackend
	handles  []osdLimitRestorer
	receipt  osdLimitsReceipt
	restored bool
}

// beginOSDLimits sets limits on every owned OSD through the MON's central
// configuration and returns once each daemon reports them effective.
func beginOSDLimits(ctx context.Context, cluster *ceph.Container, limits []osdLimit) (*osdLimitsScope, error) {
	backend := osdLimitsBackend{limits: limits, configuration: observe(cluster).Configuration, owned: make(map[string]string)}
	osds, err := cluster.OSDs(ctx)
	if err != nil {
		return nil, err
	}
	for _, osd := range osds {
		backend.ids = append(backend.ids, osd.ID)
		backend.owned["osd."+strconv.Itoa(osd.ID)] = osd.GetContainerID()
	}
	backend.temporary = func(ctx context.Context, setting ceph.ConfigSetting) (osdLimitRestorer, error) {
		handle, err := override.SetConfig(ctx, cluster, setting)
		if handle == nil {
			return nil, err
		}
		return handle, err
	}
	backend.get = func(ctx context.Context, daemon, name string) ([]byte, error) {
		return adminSocket(ctx, cluster, daemon, "config", "get", name)
	}
	return beginOSDLimitsWith(ctx, backend)
}

func beginOSDLimitsWith(ctx context.Context, backend osdLimitsBackend) (*osdLimitsScope, error) {
	s := &osdLimitsScope{backend: backend, receipt: osdLimitsReceipt{Schema: 1, Section: "osd", Owned: backend.owned, Prior: make(map[string]*ceph.ConfigEntry)}}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	seen := make(map[int]bool)
	for _, id := range backend.ids {
		if id < 0 || seen[id] || backend.owned["osd."+strconv.Itoa(id)] == "" {
			return s, errors.New("invalid owned OSD identity for limit gate")
		}
		seen[id] = true
	}
	if len(seen) == 0 {
		return s, errors.New("OSD limits require owned OSDs")
	}
	if len(backend.limits) == 0 {
		return s, errors.New("OSD limit scope selects no option")
	}
	call, stop := context.WithTimeout(ctx, 5*time.Second)
	entries, err := backend.configuration(call)
	stop()
	if err != nil {
		return s, fmt.Errorf("read selected OSD limit central entries: %w", err)
	}
	for _, limit := range backend.limits {
		name := limit.Name
		s.receipt.Prior[name] = nil
		for _, entry := range entries {
			if entry.Section == "osd" && entry.Mask == "" && entry.Name == name {
				if s.receipt.Prior[name] != nil {
					return s, errors.New("duplicate selected OSD limit configuration entry")
				}
				copy := entry
				s.receipt.Prior[name] = &copy
			}
		}
	}
	s.receipt.Before, err = s.effective(ctx)
	if err != nil {
		return s, err
	}
	for _, limit := range backend.limits {
		name := limit.Name
		call, stop := context.WithTimeout(ctx, 5*time.Second)
		handle, applyErr := backend.temporary(call, ceph.ConfigSetting{Section: "osd", Name: name, Value: limit.Value})
		stop()
		// A non-nil error does not establish that the mutation was absent.
		if handle != nil {
			s.handles = append(s.handles, handle)
		}
		if applyErr != nil {
			return s, fmt.Errorf("apply selected OSD limit %s: %w", name, applyErr)
		}
		if handle == nil {
			return s, errors.New("OSD limit apply lacks restoration ownership")
		}
	}
	target := make(map[string]map[string]string)
	for daemon := range s.receipt.Before {
		target[daemon] = make(map[string]string)
		for _, limit := range backend.limits {
			target[daemon][limit.Name] = limit.Value
		}
	}
	s.receipt.Applied, err = s.waitEffective(ctx, target)
	return s, err
}

func (s *osdLimitsScope) Receipt() osdLimitsReceipt { return s.receipt }

func (s *osdLimitsScope) Restore(ctx context.Context) error {
	if s == nil || s.restored {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var errs []error
	for i := len(s.handles) - 1; i >= 0; i-- {
		call, stop := context.WithTimeout(ctx, 5*time.Second)
		err := s.handles[i].Restore(call)
		stop()
		if err != nil {
			errs = append(errs, err)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("restore owned OSD limit configuration: %w", err)
	}
	if s.receipt.Before != nil {
		var err error
		s.receipt.Restored, err = s.waitEffective(ctx, s.receipt.Before)
		if err != nil {
			return err
		}
	}
	s.restored = true
	return nil
}

func (s *osdLimitsScope) effective(ctx context.Context) (map[string]map[string]string, error) {
	result := make(map[string]map[string]string)
	for _, id := range s.backend.ids {
		daemon := "osd." + strconv.Itoa(id)
		result[daemon] = make(map[string]string)
		for _, limit := range s.backend.limits {
			name := limit.Name
			call, stop := context.WithTimeout(ctx, 5*time.Second)
			data, err := s.backend.get(call, daemon, name)
			stop()
			if err != nil {
				return nil, fmt.Errorf("selected effective OSD limit gate %s %s: %w", daemon, name, err)
			}
			value, err := decodeOSDLimit(data, name)
			if err != nil {
				return nil, fmt.Errorf("selected effective OSD limit gate %s %s: %w", daemon, name, err)
			}
			result[daemon][name] = value
		}
	}
	return result, nil
}

func (s *osdLimitsScope) waitEffective(ctx context.Context, target map[string]map[string]string) (map[string]map[string]string, error) {
	for {
		current, err := s.effective(ctx)
		if err != nil {
			return nil, err
		}
		match := len(current) == len(target)
		for daemon, options := range target {
			for name, value := range options {
				if current[daemon][name] != value {
					match = false
				}
			}
		}
		if match {
			return current, nil
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, fmt.Errorf("all-owned-OSD limit effective gate: got %v, want %v: %w", current, target, ctx.Err())
		case <-timer.C:
		}
	}
}

func decodeOSDLimit(data []byte, name string) (string, error) {
	if len(data) > 4096 {
		return "", errors.New("selected config get exceeds bound")
	}
	// CephContext opens config_get as the first object section (ceph_context.cc
	// 574,613); JSONFormatter::print_name (Formatter.cc 210) omits the root
	// section name. The daemon handles' AdminSocket returns raw stdout unchanged.
	var result map[string]json.RawMessage
	if err := json.Unmarshal(data, &result); err != nil || len(result) != 1 || result[name] == nil {
		return "", errors.New("selected config get has invalid shape")
	}
	var text string
	if err := json.Unmarshal(result[name], &text); err != nil {
		text = string(result[name])
	}
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return "", errors.New("selected config get lacks nonnegative integer")
	}
	return strconv.FormatUint(value, 10), nil
}
