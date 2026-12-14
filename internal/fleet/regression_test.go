package fleet

import (
	"context"
	"errors"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"testing"
	"time"
)

func regressionfixture(t *testing.T) (Service, Actor, *int64) {
	n := int64(1000)
	s := Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(n, 0) }}
	a := Actor{Domain: "team/app/", Subject: "agent", Role: "observer"}
	if err := store.Update(t.Context(), s.DB, func(tx *store.Tx) error {
		for _, id := range []string{"a", "z"} {
			c := Cluster{Config: Config{ID: id, Pool: id, Source: "agent"}, Version: 2, Generation: 2, State: "ACTIVE", History: []Sample{{At: 950, GPUs: 1, Healthy: true}}, Rules: Thresholds{KV: 80, Util: 80, TTFT: 100, TPOT: 50}}
			c.save(tx, a.Domain, n)
			tx.Put("report-keys/"+a.Domain+id, []string{"initial"})
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return s, a, &n
}
func TestRegressionDelayedPeak(t *testing.T) {
	ctx := t.Context()
	s, a, now := regressionfixture(t)
	report := func(id string, at, v int64) {
		_, err := s.Report(ctx, a, Report{ID: "z", RequestID: id, Version: 2, Sample: Sample{At: at, GPUs: 1, Healthy: true, RPS: 10, TTFT: v, TPOT: 2}})
		if err != nil {
			t.Fatal(err)
		}
	}
	report("high", 995, 900)
	*now = 1010
	report("recovered", 1005, 20)
	c, err := store.Get[Cluster](ctx, s.DB, "fleet/team/app/z")
	if err != nil || len(c.Alarms) != 1 {
		t.Fatal(c, err)
	}
	row, err := store.Get[Incident](ctx, s.DB, "incident/team/app/z/"+c.Alarms[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("trigger TTFT %d, opened %d resolved %d samples %d archived peak %d", row.Alarm.Value, row.Alarm.Opened, row.Alarm.Resolved, row.Samples, row.Peak.TTFT)
	if row.Peak.TTFT != 900 {
		t.Error("triggering sample omitted from incident peak")
	}
}
func TestRegressionDuplicateSampleID(t *testing.T) {
	s, a, now := regressionfixture(t)
	report := func(id string, at int64) error {
		_, err := s.Report(t.Context(), a, Report{ID: "z", RequestID: id, Version: 2, Sample: Sample{At: at, GPUs: 1, Healthy: true}})
		return err
	}
	if err := report("replica-a", 999); err != nil {
		t.Fatal(err)
	}
	if err := report("replica-b", 999); err != nil {
		t.Fatal(err)
	}
	*now = 1001
	if err := report("replica-b", 1001); err == nil {
		t.Error("accepted two different samples with same successful request ID replica-b")
	}
}

type regressionfault struct{ store.Backend }

func (db regressionfault) Commit(ctx context.Context, reads map[string]int64, writes map[string][]byte) (bool, error) {
	if _, ok := writes["fleet/team/app/a"]; ok {
		return false, errors.New("a write unavailable")
	}
	return db.Backend.Commit(ctx, reads, writes)
}
func TestRegressionSweepStarvation(t *testing.T) {
	s, _, now := regressionfixture(t)
	s.DB = regressionfault{s.DB}
	*now = 1100
	for replica := 0; replica < 3; replica++ {
		after := ""
		for round := 0; round < 4; round++ {
			if err := s.sweep(t.Context(), &after); err == nil {
				t.Fatal("expected local failure")
			}
			*now += 5
		}
		t.Logf("planner=%d after=%q", replica, after)
	}
	c, err := store.Get[Cluster](t.Context(), s.DB, "fleet/team/app/z")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Alarms) == 0 {
		t.Errorf("z overdue %ds with no alert", *now-c.Latest().At-Freshness)
	}
}
