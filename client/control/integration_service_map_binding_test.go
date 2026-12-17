package control_test

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// serviceMapBindingSelector exclusively selects the provenance control.
const serviceMapBindingSelector = "^TestCephMonServiceMapBindingIntegration$"

// TestCephMonServiceMapBindingIntegration is the provenance control of the
// per-MON ServiceMap read in the lifecycle cell's native observations
// (integration_service_map_state_test.go). That read must come from the MON
// it is recorded for. A native client given only one MON's addresses may,
// once it has the MonMap, hunt to another MON, so the fixture now reads over
// a handle bound to the MON's rank (integration/fixture/service_map_mon_binding.go).
//
// With a native holder registered, the fixture's control opens the bound
// handle and a reference handle given only the MON's addresses (the former
// read). Both learn the map and read `status`. The control then stops that
// MON, a peon, while the other MONs keep the quorum, and both read again.
// The control passes only when:
//
//   - before the stop, the bound read is attributed to the MON and shows the
//     same ServiceMap epoch and holders as the reference read;
//   - after the stop, the bound read is unavailable or unattributed: a
//     stopped MON answers nothing, so an attributed answer would be another
//     MON's map recorded as this one's;
//   - after the stop, the reference read is answered, by another MON: the
//     hazard the binding removes is present in the same run.
//
// The stopped MON is then started and the full quorum restored. This is a
// check of the diagnostic read, not of the Go client and not an explanation
// of any lifecycle failure. It runs only when exclusively selected.
//
//scenario:row mon-mgr.aes256k.ip4.t-monservicemapbinding key=aes256k service=aes256k family=4 stress=
//scenario:covers CLIENT to MON/MGR
//fixture:isolated the control stops a MON, and cleanup kills a live holder without proving its service map entry is gone
func TestCephMonServiceMapBindingIntegration(t *testing.T) {
	if selected := flag.Lookup("test.run"); selected == nil || selected.Value.String() != serviceMapBindingSelector {
		t.Skip("MON binding control requires its exclusive selector " + serviceMapBindingSelector)
	}
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" {
		t.Skip("MON binding control requires the disposable fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	// The Go client only reads the owned topology for the restore barrier.
	c, err := control.Dial(ctx, controltest.NativeOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	initial := c.Snapshot()
	_ = c.Close()
	members := initial.Monitor.Members
	if len(members) < 3 {
		t.Fatal("MON binding control needs three MONs", members)
	}
	// The highest rank is a peon of a fresh full quorum; the fixture refuses
	// the leader.
	name := members[len(members)-1].Name

	holder := serviceLifecycleToken(t)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		r, err := observeNativeServiceHolder(cleanup, controlDir, holder, "cleanup")
		if err != nil {
			t.Error("native holder cleanup", err)
			return
		}
		if r.Holder != nil && r.Holder.Alive && !r.Killed {
			t.Error("native holder survived cleanup")
		}
	})
	start, err := observeNativeServiceHolder(ctx, controlDir, holder, "start")
	if err != nil {
		t.Fatal("start native holder", err)
	}
	ready, err := serviceHolderReady(start)
	if err != nil {
		t.Fatal(err)
	}
	waitServiceHolder(t, ctx, controlDir, holder, "registered", func(r nativeServiceHolderReceipt) bool {
		return serviceHolderPresent(r, ready) && r.Holder != nil && r.Holder.Alive
	})

	stopped := true // ownership precedes the request: the control may have stopped it
	defer func() {
		if !stopped {
			return
		}
		restore, stop := context.WithTimeout(context.Background(), 180*time.Second)
		defer stop()
		if err := testcluster.ControlDaemon(restore, controlDir, "start", "mon", name); err != nil {
			t.Error("restore stopped MON", err)
			return
		}
		if err := serviceLifecycleQuorum(restore, controlDir, initial); err != nil {
			t.Error("restore full native quorum", err)
		}
	}()
	token := serviceLifecycleToken(t)
	if err := testcluster.RequestControl(ctx, controlDir, "service-map-mon-binding", "service-map-mon-binding-completed", token, name); err != nil {
		t.Fatal("MON binding control", err)
	}
	r, err := readServiceMapBindingReceipt(controlDir, token, name)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("MON binding control: %s", r)
	if err := serviceMapBindingHeld(r, start.Daemon); err != nil {
		t.Fatal(err)
	}

	stopped = false
	if err := testcluster.ControlDaemon(ctx, controlDir, "start", "mon", name); err != nil {
		stopped = true
		t.Fatal("restart MON", err)
	}
	if err := serviceLifecycleQuorum(ctx, controlDir, initial); err != nil {
		t.Fatal(err)
	}
	if r, err := observeNativeServiceHolder(ctx, controlDir, holder, "release"); err != nil || r.State != "released" {
		t.Fatal("native holder release", err)
	}
}

// serviceMapBindingRead is one read of the fixture's receipt.
type serviceMapBindingRead struct {
	Source          string `json:"source"`
	Reason          string `json:"reason"`
	ServiceMapEpoch uint32 `json:"service_map_epoch"`
	Holders         []struct {
		Daemon string `json:"daemon"`
		GID    uint64 `json:"gid"`
	} `json:"holders"`
	ReplyMonmapEpoch uint32                    `json:"reply_monmap_epoch"`
	Interval         *serviceLifecycleInterval `json:"interval"`
}

func (r serviceMapBindingRead) String() string {
	if r.Source != "attributed" && r.Source != "answered" {
		return fmt.Sprintf("%s (%s)", r.Source, r.Reason)
	}
	daemons := make([]string, len(r.Holders))
	for i, h := range r.Holders {
		daemons[i] = h.Daemon
	}
	return fmt.Sprintf("%s ServiceMap e%d %v (monmap e%d)", r.Source, r.ServiceMapEpoch, daemons, r.ReplyMonmapEpoch)
}

type serviceMapBindingReads struct {
	Bound     serviceMapBindingRead `json:"bound"`
	Reference serviceMapBindingRead `json:"reference"`
}

// serviceMapBindingReceipt is the fixture's serviceMapMonBindingReceiptV1.
type serviceMapBindingReceipt struct {
	Token   string   `json:"token"`
	Mon     string   `json:"mon"`
	Leader  string   `json:"leader"`
	Quorum  []string `json:"quorum"`
	Binding struct {
		MonmapEpoch uint32 `json:"monmap_epoch"`
		Rank        *int   `json:"rank"`
		Error       string `json:"error"`
	} `json:"binding"`
	Before    *serviceMapBindingReads   `json:"before"`
	Ready     *time.Time                `json:"ready"`
	Stop      *serviceLifecycleInterval `json:"stop"`
	StopError string                    `json:"stop_error"`
	Resumed   *time.Time                `json:"resumed"`
	After     *serviceMapBindingReads   `json:"after"`
	Error     string                    `json:"error"`
}

func (r serviceMapBindingReceipt) String() string {
	s := fmt.Sprintf("mon.%s (leader %s, quorum %v)", r.Mon, r.Leader, r.Quorum)
	if r.Binding.Rank != nil {
		s += fmt.Sprintf(" bound to rank %d of monmap e%d", *r.Binding.Rank, r.Binding.MonmapEpoch)
	} else {
		s += " unbound (" + r.Binding.Error + ")"
	}
	if r.Before != nil {
		s += fmt.Sprintf("; before: bound %s, reference %s", r.Before.Bound, r.Before.Reference)
	}
	if r.Stop != nil {
		s += fmt.Sprintf("; stop [%s]", *r.Stop)
	}
	if r.After != nil {
		s += fmt.Sprintf("; after: bound %s, reference %s", r.After.Bound, r.After.Reference)
	}
	if r.StopError != "" {
		s += "; stop error: " + r.StopError
	}
	if r.Error != "" {
		s += "; error: " + r.Error
	}
	return s
}

func readServiceMapBindingReceipt(controlDir, token, mon string) (serviceMapBindingReceipt, error) {
	var r serviceMapBindingReceipt
	data, err := os.ReadFile(filepath.Join(controlDir, "service-map-mon-binding.json"))
	if err == nil && len(data) > 1<<20 {
		err = fmt.Errorf("receipt of %d bytes", len(data))
	}
	if err == nil {
		err = json.Unmarshal(data, &r)
	}
	if err == nil && (r.Token != token || r.Mon != mon) {
		err = errors.New("MON binding receipt belongs to another request")
	}
	return r, err
}

// serviceMapBindingHeld is the control's verdict; daemon is the registered
// holder both reads must show before the stop.
func serviceMapBindingHeld(r serviceMapBindingReceipt, daemon string) error {
	switch {
	case r.Error != "" || r.StopError != "":
		return fmt.Errorf("MON binding control did not run: %s", r)
	case r.Binding.Rank == nil || r.Binding.MonmapEpoch == 0 || r.Before == nil || r.After == nil || r.Stop == nil || r.Ready == nil || r.Resumed == nil:
		return fmt.Errorf("MON binding receipt is incomplete: %s", r)
	}
	before, after := *r.Before, *r.After
	if before.Bound.Source != "attributed" || before.Reference.Source != "answered" {
		return fmt.Errorf("before the stop the bound read was %s and the reference read %s", before.Bound, before.Reference)
	}
	names := func(read serviceMapBindingRead) []string {
		daemons := make([]string, len(read.Holders))
		for i, h := range read.Holders {
			daemons[i] = h.Daemon
		}
		return daemons
	}
	if before.Bound.ServiceMapEpoch != before.Reference.ServiceMapEpoch || !slices.Equal(names(before.Bound), names(before.Reference)) ||
		!slices.Contains(names(before.Bound), daemon) {
		return fmt.Errorf("the bound read projects another ServiceMap than the former read: bound %s, reference %s, holder %s", before.Bound, before.Reference, daemon)
	}
	for _, read := range []serviceMapBindingRead{before.Bound, before.Reference, after.Bound, after.Reference} {
		if read.Interval == nil {
			return errors.New("a MON binding read has no interval")
		}
	}
	if before.Bound.Interval.Ended.After(*r.Ready) || before.Reference.Interval.Ended.After(*r.Ready) || r.Ready.After(r.Stop.Started) ||
		r.Stop.Ended.After(*r.Resumed) || r.Resumed.After(after.Bound.Interval.Started) || r.Resumed.After(after.Reference.Interval.Started) {
		return fmt.Errorf("MON binding reads are not ordered around the stop: %s", r)
	}
	if after.Bound.Source == "attributed" || after.Bound.Source == "answered" {
		return fmt.Errorf("misbound read: the read bound to stopped mon.%s was answered (%s)", r.Mon, after.Bound)
	}
	if after.Reference.Source != "answered" {
		return fmt.Errorf("the reference read was not answered after mon.%s stopped (%s); the control did not show the hazard", r.Mon, after.Reference)
	}
	return nil
}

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
