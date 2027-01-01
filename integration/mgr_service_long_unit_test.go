package integration_test

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

// The Python oracle tests consume the same fixtures. Compare the actual Go
// serialization, including omitted optional maps, against that shared input.
func TestServiceWatchRequestMatchesNativeOracleInputs(t *testing.T) {
	data, err := os.ReadFile("testdata/mgr-service-watch.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixtures map[string]any
	if err := json.Unmarshal(data, &fixtures); err != nil {
		t.Fatal(err)
	}
	for name, request := range map[string]serviceWatchRequest{
		"open":   serviceWatchInput("svc", "d1", "present", map[string]string{"zone": "a"}, map[string]string{"state": "up"}, nil),
		"report": serviceWatchInput("svc", "d1", "present", map[string]string{"zone": "a"}, map[string]string{"state": "busy"}, map[string]string{"t": "2"}),
		"absent": serviceWatchInput("svc", "d1", "absent", nil, nil, nil),
	} {
		raw, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		var actual any
		if err := json.Unmarshal(raw, &actual); err != nil || !reflect.DeepEqual(actual, fixtures[name]) {
			t.Fatalf("%s Go serialization differs from the native oracle input: %s (%v)", name, raw, err)
		}
	}
}
