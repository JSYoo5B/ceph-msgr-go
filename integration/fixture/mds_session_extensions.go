package main

import (
	"encoding/json"
	"fmt"
)

var capMDSSessionExtensions = defineExclusiveCapability(fixtureMDSCephFSCompletion, "mds-session-extensions",
	"run one session extension test with owned rank-zero client counter reads",
	"MDS_FRESH=1 MDS_CEPHFS_COMPLETION=1", nil)

// Keep only counters of the observed Go client on the owned filesystem.
func clientCapCounters(data []byte, fs string, gid uint64) (map[string]uint64, error) {
	var dump map[string]json.RawMessage
	if err := json.Unmarshal(data, &dump); err != nil {
		return nil, err
	}
	group := dump["mds_client_metrics-"+fs]
	if group == nil {
		return nil, nil
	}
	var rows []struct {
		Labels   map[string]string          `json:"labels"`
		Counters map[string]json.RawMessage `json:"counters"`
	}
	if err := json.Unmarshal(group, &rows); err != nil {
		return nil, err
	}
	var out map[string]uint64
	for _, row := range rows {
		if row.Labels["client"] != fmt.Sprintf("client.%d", gid) || row.Labels["rank"] != "0" {
			continue
		}
		if out != nil {
			return nil, fmt.Errorf("duplicate client metric labels")
		}
		out = map[string]uint64{}
		for _, name := range []string{"cap_hits", "cap_miss"} {
			var v *uint64
			if err := json.Unmarshal(row.Counters[name], &v); err != nil || v == nil {
				return nil, fmt.Errorf("missing client counter %s", name)
			}
			out[name] = *v
		}
	}
	return out, nil
}
