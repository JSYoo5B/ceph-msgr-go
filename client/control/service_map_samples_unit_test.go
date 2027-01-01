package control_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
)

func TestServiceLifecycleSamplesReport(t *testing.T) {
	ended := time.Date(2026, 11, 26, 22, 16, 3, 0, time.UTC)
	base := serviceLifecycleSamples{Watch: 7, Ended: ended, MON: 9, MONStart: ended.Add(time.Second), MONEnd: ended.Add(2 * time.Second), MGR: 9, MGRAt: ended.Add(3 * time.Second)}
	for _, c := range []struct {
		name  string
		edit  func(*serviceLifecycleSamples)
		want  []string
		never []string
	}{
		{"map read after the deadline", func(s *serviceLifecycleSamples) { s.MONHolds = true },
			[]string{"later fresh MON session read epoch 9 holding the wanted state between 2026-11-26T22:16:04Z", "its read ended 2026-11-26T22:16:03Z"}, nil},
		{"older fresh session than the MGR's MON-fed copy", func(s *serviceLifecycleSamples) { s.MON = 7 },
			[]string{"read epoch 7 without the wanted state", "MGR's received ServiceMap epoch 9"}, nil},
		{"failed fresh dial", func(s *serviceLifecycleSamples) { s.MON, s.MONErr = 0, errors.New("fresh dial: refused") },
			[]string{"later fresh MON session unread (fresh dial: refused)"}, []string{"read epoch"}},
		{"unread fresh session", func(s *serviceLifecycleSamples) { s.MON = 0 },
			[]string{"later fresh MON session delivered no map"}, []string{"read epoch"}},
		{"unread MGR", func(s *serviceLifecycleSamples) { s.MGRErr = errors.New("oracle") },
			[]string{"MGR's received ServiceMap unread (oracle)"}, []string{"MGR's received ServiceMap epoch"}},
	} {
		s := base
		c.edit(&s)
		got := s.String()
		// No report names a cause from samples taken after the read.
		c.never = append(c.never, []string{"missed", "stall", "behind", "not advancing"}...)
		for _, want := range append(c.want, "watch last delivered epoch 7", "no cause is classified") {
			if !strings.Contains(got, want) {
				t.Errorf("%s: %q lacks %q", c.name, got, want)
			}
		}
		for _, never := range c.never {
			if strings.Contains(got, never) {
				t.Errorf("%s: %q contains %q", c.name, got, never)
			}
		}
	}
}

func TestServiceLifecycleCursorAcrossPhases(t *testing.T) {
	failed := errors.New("context deadline exceeded")
	for _, c := range []struct {
		name string
		maps []uint32
		// accepted is the epoch each successful phase reads up to; the next
		// phase then fails.
		accepted []uint32
		watch    uint32
	}{
		{"no new map in recovery", []uint32{5, 7}, []uint32{7}, 7},
		{"no new map in removal", []uint32{7, 9}, []uint32{7, 9}, 9},
		{"unaccepted map before the failure", []uint32{7, 8}, []uint32{7}, 8},
	} {
		maps := c.maps
		next := func() (control.ServiceMap, error) {
			if len(maps) == 0 {
				return control.ServiceMap{}, failed
			}
			m := control.ServiceMap{Epoch: maps[0]}
			maps = maps[1:]
			return m, nil
		}
		var cursor serviceLifecycleCursor
		for _, epoch := range c.accepted {
			m, stall, err := cursor.read(next, func(m control.ServiceMap) bool { return m.Epoch >= epoch })
			if err != nil || stall != nil || m.Epoch != epoch {
				t.Fatalf("%s: phase up to %d: %+v %+v %v", c.name, epoch, m, stall, err)
			}
		}
		_, stall, err := cursor.read(next, func(m control.ServiceMap) bool { return m.Epoch >= 100 })
		if !errors.Is(err, failed) || stall == nil || stall.Watch != c.watch || stall.Ended.IsZero() {
			t.Errorf("%s: failed phase %+v err %v; want the cursor at %d", c.name, stall, err, c.watch)
		}
	}
}
