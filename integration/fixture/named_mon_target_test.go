package main

import (
	"encoding/json"
	"strings"
	"testing"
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

func TestNamedMonAddArgumentReproducesOnlyDefaultIPv4Addresses(t *testing.T) {
	before := namedMonTestMap(t, namedMonTestBefore)
	c, _ := before.member("c")
	if got, err := namedMonAddArgument(c.PublicAddrs.Addrvec); err != nil || got != "10.0.0.4" {
		t.Fatal("default pair", got, err)
	}
	if got, err := namedMonAddArgument(c.PublicAddrs.Addrvec[:1]); err != nil || got != "10.0.0.4:3300" {
		t.Fatal("lone v2", got, err)
	}
	for _, addrvec := range [][]namedMonAddress{
		nil,
		{{"v2", "10.0.0.4:3301", 0}},
		{{"v2", "10.0.0.4:3300", 7}},
		{{"v1", "10.0.0.4:6789", 0}},
		{{"v2", "10.0.0.4:3300", 0}, {"v1", "10.0.0.5:6789", 0}},
		{{"v2", "10.0.0.4:3300", 0}, {"v1", "10.0.0.4:6790", 0}},
		{{"v2", "[fd00::4]:3300", 0}},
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
