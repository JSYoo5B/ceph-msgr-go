package control_test

import (
	"strings"
	"testing"
	"time"
)

func TestServiceMapBindingVerdict(t *testing.T) {
	at := time.Date(2026, 12, 5, 1, 0, 0, 0, time.UTC)
	interval := func(from, to int) *serviceLifecycleInterval {
		return &serviceLifecycleInterval{Started: at.Add(time.Duration(from) * time.Second), Ended: at.Add(time.Duration(to) * time.Second)}
	}
	moment := func(s int) *time.Time { m := at.Add(time.Duration(s) * time.Second); return &m }
	read := func(source string, epoch uint32, from, to int, daemons ...string) serviceMapBindingRead {
		r := serviceMapBindingRead{Source: source, ServiceMapEpoch: epoch, ReplyMonmapEpoch: 1, Interval: interval(from, to)}
		for _, d := range daemons {
			r.Holders = append(r.Holders, struct {
				Daemon string `json:"daemon"`
				GID    uint64 `json:"gid"`
			}{d, 4401})
		}
		return r
	}
	valid := func() serviceMapBindingReceipt {
		rank := 2
		r := serviceMapBindingReceipt{Token: "t", Mon: "c", Leader: "a", Quorum: []string{"a", "b", "c"},
			Before: &serviceMapBindingReads{read("attributed", 7, 1, 2, "holder-x"), read("answered", 7, 1, 2, "holder-x")},
			Ready:  moment(3), Stop: interval(3, 8), Resumed: moment(9),
			After: &serviceMapBindingReads{serviceMapBindingRead{Source: "unavailable", Reason: "code -110: timed out", Interval: interval(9, 24)},
				read("answered", 7, 9, 12, "holder-x")}}
		r.Binding.Rank, r.Binding.MonmapEpoch = &rank, 1
		return r
	}
	if err := serviceMapBindingHeld(valid(), "holder-x"); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		edit func(*serviceMapBindingReceipt)
		want string
	}{
		// What the control exists to catch: the bound read answered by
		// another MON while its own was stopped.
		"misbound":  {func(r *serviceMapBindingReceipt) { r.After.Bound = read("attributed", 7, 9, 12, "holder-x") }, "misbound read"},
		"unattr ok": {func(r *serviceMapBindingReceipt) { r.After.Bound.Source = "unattributed" }, ""},
		"no hazard": {func(r *serviceMapBindingReceipt) {
			r.After.Reference = serviceMapBindingRead{Source: "unavailable", Interval: interval(9, 24)}
		}, "did not show the hazard"},
		"projection":  {func(r *serviceMapBindingReceipt) { r.Before.Reference.ServiceMapEpoch = 8 }, "another ServiceMap"},
		"no holder":   {func(r *serviceMapBindingReceipt) { r.Before.Bound.Holders, r.Before.Reference.Holders = nil, nil }, "another ServiceMap"},
		"bound first": {func(r *serviceMapBindingReceipt) { r.Before.Bound.Source = "unavailable" }, "before the stop"},
		"order":       {func(r *serviceMapBindingReceipt) { r.After.Bound.Interval = interval(5, 20) }, "not ordered"},
		"stop failed": {func(r *serviceMapBindingReceipt) { r.StopError = "docker" }, "did not run"},
		"unbound":     {func(r *serviceMapBindingReceipt) { r.Binding.Rank = nil }, "incomplete"},
		"no after":    {func(r *serviceMapBindingReceipt) { r.After = nil }, "incomplete"},
	} {
		r := valid()
		c.edit(&r)
		err := serviceMapBindingHeld(r, "holder-x")
		if c.want == "" {
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", name, err, c.want)
		}
	}
}
