package connect

import "testing"

func BenchmarkMonTargets3Seeds(b *testing.B) {
	b.ReportAllocs()
	seeds := []string{"192.0.2.1:3300", "192.0.2.2:3300", "192.0.2.3:3300"}
	pref := MonPreference{Endpoint: seeds[2]}
	for b.Loop() {
		targets, failures := MonTargets(seeds, nil, pref)
		if len(failures) > 0 || len(targets) != 3 || targets[0].Endpoint != pref.Endpoint {
			b.Fatal(targets, failures)
		}
	}
}
