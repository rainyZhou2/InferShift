package fleet

import (
	"testing"

	"infershift/internal/model"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestLatencyAlertsRequireObservedRecovery(t *testing.T) {
	s := Service{DB: &testutil.Memory{}}
	c := Cluster{Config: register().Config, State: "ACTIVE", Rules: register().Rules, History: []Sample{{At: 1000, GPUs: 1, Healthy: true, RPS: 100, TTFT: 800, TPOT: 90}}}
	assess := func(now int64) error {
		return store.Update(t.Context(), s.DB, func(tx *store.Tx) error { return s.assess(tx, admin.Domain, &c, now) })
	}
	if err := assess(1000); err != nil {
		t.Fatal(err)
	}
	c.History[0].TTFT, c.History[0].TPOT = 0, 0
	if err := assess(1001); err != nil {
		t.Fatal(err)
	}
	if len(c.Alarms) != 3 || c.Alarms[0].Resolved != 0 || c.Alarms[1].Resolved != 0 || c.Alarms[2].Kind != "LATENCY_MISSING" {
		t.Fatal(c.Alarms)
	}
	sample := map[string]any{"At": 1002, "GPUs": 1, "RPS": 100, "TTFT": 300, "TPOT": 0, "Latency": "SINGLE_TOKEN", "Healthy": true, "Active": 0, "Util": 0, "KV": 0, "Drained": false, "Peers": []string{}}
	if err := model.Decode(model.Canonical(sample), &c.History[0]); err != nil || !c.Latest().valid(1002) {
		t.Fatal(err, c.Latest())
	}
	if err := assess(1002); err != nil {
		t.Fatal(err)
	}
	if c.Alarms[0].Resolved != 1002 || c.Alarms[1].Resolved != 0 || c.Alarms[2].Resolved != 1002 {
		t.Fatal(c.Alarms)
	}
	c.History[0].TPOT = 35
	if c.Latest().valid(1002) {
		t.Fatal("single-token sample with TPOT accepted")
	}
}
