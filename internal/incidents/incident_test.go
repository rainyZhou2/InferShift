package incidents

import (
	"infershift/internal/fleet"
	"testing"
)

func TestExplain(t *testing.T) {
	c := fleet.Cluster{Config: fleet.Config{ID: "sh", Pool: "gpu"}, Alarms: []fleet.Alarm{{ID: "a", Kind: "TTFT", Opened: 100, AckAt: 105, Resolved: 111}}, History: []fleet.Sample{{At: 99, TTFT: 10}, {At: 102, TTFT: 50}, {At: 120, TTFT: 1000}}}
	v := analyze(c.ID, fleet.LegacyIncident(&c, c.Alarms[0]), map[string][]string{"api": {"gpu"}, "other": {}}, 150)
	if v.Peak.TTFT != 50 || len(v.Affected) != 2 || v.DurationSec != 11 || len(v.Timeline) != 3 {
		t.Fatal(v)
	}
}
