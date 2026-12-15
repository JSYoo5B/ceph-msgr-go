package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func namedMonTestMap(t *testing.T, text string) namedMonMap {
	t.Helper()
	var m namedMonMap
	if err := json.Unmarshal([]byte(text), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

const namedMonTestBefore = `{"epoch":3,"fsid":"f","mons":[
 {"rank":0,"name":"a","public_addrs":{"addrvec":[{"type":"v2","addr":"10.0.0.2:3300","nonce":0},{"type":"v1","addr":"10.0.0.2:6789","nonce":0}]}},
 {"rank":1,"name":"b","public_addrs":{"addrvec":[{"type":"v2","addr":"10.0.0.3:3300","nonce":0},{"type":"v1","addr":"10.0.0.3:6789","nonce":0}]}},
 {"rank":2,"name":"c","public_addrs":{"addrvec":[{"type":"v2","addr":"10.0.0.4:3300","nonce":0},{"type":"v1","addr":"10.0.0.4:6789","nonce":0}]}}]}`

const namedMonTestAfter = `{"epoch":5,"fsid":"f","mons":[
 {"rank":0,"name":"a","public_addrs":{"addrvec":[{"type":"v2","addr":"10.0.0.2:3300","nonce":0},{"type":"v1","addr":"10.0.0.2:6789","nonce":0}]}},
 {"rank":1,"name":"b","public_addrs":{"addrvec":[{"type":"v2","addr":"10.0.0.3:3300","nonce":0},{"type":"v1","addr":"10.0.0.3:6789","nonce":0}]}},
 {"rank":2,"name":"d","public_addrs":{"addrvec":[{"type":"v2","addr":"10.0.0.4:3300","nonce":0},{"type":"v1","addr":"10.0.0.4:6789","nonce":0}]}}]}`

func TestNamedMonAddArgumentReproducesOnlyDefaultAddresses(t *testing.T) {
	before := namedMonTestMap(t, namedMonTestBefore)
	c, _ := before.member("c")
	if got, err := namedMonAddArgument(c.PublicAddrs.Addrvec); err != nil || got != "10.0.0.4" {
		t.Fatal("default pair", got, err)
	}
	if got, err := namedMonAddArgument(c.PublicAddrs.Addrvec[:1]); err != nil || got != "10.0.0.4:3300" {
		t.Fatal("lone v2", got, err)
	}
	v6 := []namedMonAddress{{"v2", "[fd00::4]:3300", 0}, {"v1", "[fd00::4]:6789", 0}}
	if got, err := namedMonAddArgument(v6); err != nil || got != "fd00::4" {
		t.Fatal("IPv6 default pair", got, err)
	}
	if got, err := namedMonAddArgument(v6[:1]); err != nil || got != "[fd00::4]:3300" {
		t.Fatal("IPv6 lone v2", got, err)
	}
	for _, addrvec := range [][]namedMonAddress{
		nil,
		{{"v2", "10.0.0.4:3301", 0}},
		{{"v2", "10.0.0.4:3300", 7}},
		{{"v1", "10.0.0.4:6789", 0}},
		{{"v2", "10.0.0.4:3300", 0}, {"v1", "10.0.0.5:6789", 0}},
		{{"v2", "10.0.0.4:3300", 0}, {"v1", "10.0.0.4:6790", 0}},
		{{"v2", "[fd00::4%eth0]:3300", 0}},
		{{"v2", "[::ffff:10.0.0.4]:3300", 0}},
		{v6[0], {"v1", "[fd00::5]:6789", 0}},
	} {
		if got, err := namedMonAddArgument(addrvec); err == nil {
			t.Fatal("non-default address vector accepted", addrvec, got)
		}
	}
}

func TestNamedMonRenamedRequiresTheSameAddressUnderTheNewName(t *testing.T) {
	before, after := namedMonTestMap(t, namedMonTestBefore), namedMonTestMap(t, namedMonTestAfter)
	if err := namedMonRenamed(before, after, "c", "d"); err != nil {
		t.Fatal(err)
	}
	// The thawed MON's rejoin renames the address back.
	if err := namedMonRenamed(after, namedMonTestMap(t, strings.Replace(namedMonTestBefore, `"epoch":3`, `"epoch":6`, 1)), "d", "c"); err != nil {
		t.Fatal(err)
	}
	if namedMonRenamed(after, before, "d", "c") == nil {
		t.Fatal("an older map accepted as the rename back")
	}
	for name, mutate := range map[string]func(*namedMonMap){
		"c kept":        func(m *namedMonMap) { m.Mons[2].Name = "c" },
		"same epoch":    func(m *namedMonMap) { m.Epoch = 3 },
		"other FSID":    func(m *namedMonMap) { m.FSID = "g" },
		"moved address": func(m *namedMonMap) { m.Mons[2].PublicAddrs.Addrvec[0].Addr = "10.0.0.9:3300" },
		"other rank":    func(m *namedMonMap) { m.Mons[2].Rank = 3 },
		"b changed":     func(m *namedMonMap) { m.Mons[1].PublicAddrs.Addrvec = m.Mons[1].PublicAddrs.Addrvec[:1] },
		"extra member":  func(m *namedMonMap) { m.Mons = append(m.Mons, m.Mons[0]) },
	} {
		changed := namedMonTestMap(t, namedMonTestAfter)
		mutate(&changed)
		if namedMonRenamed(before, changed, "c", "d") == nil {
			t.Fatal("accepted", name)
		}
	}
}

func TestNamedMonProcessServesTheRestoredMapInQuorum(t *testing.T) {
	renamed := namedMonTestMap(t, namedMonTestAfter)
	restored := namedMonTestMap(t, strings.Replace(namedMonTestBefore, `"epoch":3`, `"epoch":6`, 1))
	if !namedMonProcessServes(namedMonProcessStatus{Name: "c", Rank: 2, State: "peon", MonMap: restored}, restored) {
		t.Fatal("restored map refused")
	}
	for name, status := range map[string]namedMonProcessStatus{
		"renamed map": {Name: "c", Rank: 2, State: "peon", MonMap: renamed},
		"older map":   {Name: "c", Rank: 2, State: "peon", MonMap: namedMonTestMap(t, namedMonTestBefore)},
		"probing":     {Name: "c", Rank: 2, State: "probing", MonMap: restored},
		"electing":    {Name: "c", Rank: 2, State: "electing", MonMap: restored},
		"no rank":     {Name: "c", Rank: -1, State: "peon", MonMap: restored},
		"other name":  {Name: "d", Rank: 2, State: "peon", MonMap: restored},
	} {
		if namedMonProcessServes(status, restored) {
			t.Fatal("accepted", name)
		}
	}
}

// A resume after a failed freeze runs even when the request was canceled,
// but under its own bound: a stalled resume returns its deadline error
// instead of holding the control loop, and nothing else is done with the
// lease, which the cluster still holds and resumes at Terminate.
func TestNamedMonResumeAfterFailureIsBoundedAndKeepsItsError(t *testing.T) {
	request, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	if err := namedMonResumeAfterFailure(request, time.Minute, func(ctx context.Context) error {
		calls++
		return ctx.Err()
	}); err != nil || calls != 1 {
		t.Fatal("canceled request did not resume", calls, err)
	}
	const bound = 50 * time.Millisecond
	stalled := errors.New("resume never ended")
	start := time.Now()
	err := namedMonResumeAfterFailure(request, bound, func(ctx context.Context) error {
		calls++
		if deadline, ok := ctx.Deadline(); !ok || deadline.After(start.Add(bound+time.Second)) {
			return errors.New("resume call has no bound of its own")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
			return stalled
		}
	})
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, stalled) || calls != 2 || time.Since(start) > 2*time.Second {
		t.Fatal("stalled resume was not bounded or lost its error", calls, time.Since(start), err)
	}
	failed := errors.New("unpause refused")
	if err := namedMonResumeAfterFailure(request, time.Minute, func(context.Context) error {
		calls++
		return failed
	}); !errors.Is(err, failed) || calls != 3 {
		t.Fatal("failed resume lost its error or was retried", calls, err)
	}
}
