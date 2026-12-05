package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

const serviceMapBindingStatus = `{"monmap":{"epoch":3,"num_mons":3},"servicemap":{"epoch":12,"services":{"ceph-msgr":{"daemons":{"summary":"","h-a":{"gid":4401,"start_epoch":9}}}}}}`

func serviceMapStatusRecord(code int, status, failure string) *serviceMapStatusOutput {
	at := time.Date(2026, 12, 5, 1, 2, 3, 0, time.UTC)
	return &serviceMapStatusOutput{Started: at, Ended: at.Add(time.Second), Code: &code, Status: json.RawMessage(status), Error: failure}
}

func TestServiceMapMonReadIsAttributedOnlyToItsBinding(t *testing.T) {
	rank := 1
	binding := publicBinding(serviceMapBindingOutput{MonmapEpoch: 3, Rank: &rank})
	if binding.Error != "" {
		t.Fatal(binding.Error)
	}
	r := attributeServiceMapRead(binding, serviceMapStatusRecord(0, serviceMapBindingStatus, ""))
	if r.Source != "attributed" || r.ServiceMapEpoch != 12 || r.ReplyMonmapEpoch != 3 ||
		!reflect.DeepEqual(r.Holders, []serviceMapLifecycleHolder{{"h-a", 4401, 9}}) || r.Interval == nil {
		t.Fatalf("bound read %+v", r)
	}
	// A reply from another MonMap epoch could come from a renumbered rank:
	// it keeps no map.
	other := strings.Replace(serviceMapBindingStatus, `"epoch":3`, `"epoch":4`, 1)
	r = attributeServiceMapRead(binding, serviceMapStatusRecord(0, other, ""))
	if r.Source != "unattributed" || r.ServiceMapEpoch != 0 || len(r.Holders) != 0 || !strings.Contains(r.Reason, "e4 is not the binding's e3") {
		t.Fatalf("other-epoch read %+v", r)
	}
	for name, c := range map[string]struct {
		binding serviceMapMonBinding
		query   *serviceMapStatusOutput
		reason  string
	}{
		"timed out":        {binding, serviceMapStatusRecord(-110, "", "timed out"), "code -110: timed out"},
		"connect failed":   {binding, &serviceMapStatusOutput{Error: "OSError: connect timed out"}, "OSError: connect timed out"},
		"not read":         {binding, nil, "not read"},
		"no monmap":        {binding, serviceMapStatusRecord(0, `{"servicemap":{"epoch":12,"services":{}}}`, ""), "status without a monmap epoch"},
		"no servicemap":    {binding, serviceMapStatusRecord(0, `{"monmap":{"epoch":3}}`, ""), "status without a servicemap"},
		"unbound":          {publicBinding(serviceMapBindingOutput{Error: "BindingError: mon.z is not once in monmap e3"}), serviceMapStatusRecord(0, serviceMapBindingStatus, ""), "unbound: BindingError"},
		"binding unproven": {publicBinding(serviceMapBindingOutput{MonmapEpoch: 3}), serviceMapStatusRecord(0, serviceMapBindingStatus, ""), "unbound: oracle reported no binding"},
	} {
		r := attributeServiceMapRead(c.binding, c.query)
		if r.Source != "unavailable" || r.ServiceMapEpoch != 0 || len(r.Holders) != 0 || !strings.Contains(r.Reason, c.reason) {
			t.Errorf("%s: %+v", name, r)
		}
	}
	// The oracle's own failure is an unavailable read over the run's interval.
	run := serviceMapInterval{Started: time.Unix(10, 0).UTC(), Ended: time.Unix(70, 0).UTC()}
	b, r := decodeServiceMapMonQuery(nil, errors.New("exit=1"), run)
	if b.Error != "exit=1" || r.Source != "unavailable" || r.Interval == nil || *r.Interval != run {
		t.Fatalf("oracle failure %+v %+v", b, r)
	}
	b, r = decodeServiceMapMonQuery([]byte(`{"binding":{"monmap_epoch":3,"rank":0,"started":"2026-12-05T01:02:03.000001Z","ended":"2026-12-05T01:02:04Z"},"query":{"started":"2026-12-05T01:02:04Z","ended":"2026-12-05T01:02:05Z","code":0,"status":`+serviceMapBindingStatus+`}}`), nil, run)
	if b.MonmapEpoch != 3 || b.Rank == nil || *b.Rank != 0 || b.Interval == nil || r.Source != "attributed" || r.Interval.Ended.Sub(r.Interval.Started) != time.Second {
		t.Fatalf("oracle query %+v %+v", b, r)
	}
}

// The oracle is staged into /out by the *_oracle.py rule of stageAssets.
func TestServiceMapMonBindingOracleIsStaged(t *testing.T) {
	if name := filepath.Base(serviceMapMonBindingOracle); !strings.HasSuffix(name, "_oracle.py") {
		t.Fatal(name)
	}
	if _, err := os.Stat(filepath.Join("..", "..", "tools", filepath.Base(serviceMapMonBindingOracle))); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "mon-1", "b.c"} {
		if !serviceMapMonName.MatchString(name) {
			t.Error("MON name refused", name)
		}
	}
	for _, name := range []string{"", "A", "a b", "../a", "-a"} {
		if serviceMapMonName.MatchString(name) {
			t.Error("MON name admitted", name)
		}
	}
}
