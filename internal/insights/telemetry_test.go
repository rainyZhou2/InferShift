package insights

import (
	"errors"
	"testing"
	"time"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/platform"
	"infershift/internal/store"
)

func cluster() fleet.Cluster {
	return fleet.Cluster{Config: fleet.Config{ID: "east", Pool: "chat-b", Name: "East", Source: "source"}, State: "ACTIVE", Version: 1, Generation: 1, Rules: fleet.Thresholds{Util: 85, KV: 85, TTFT: 500, TPOT: 50}}
}
func measurements() []fleet.Sample {
	rows := []fleet.Sample{}
	for i := int64(0); i < 20; i++ {
		rows = append(rows, fleet.Sample{At: 1800000000 + i*10, GPUs: 8, Util: 60 + i, KV: 40, RPS: 100 + i*2, TTFT: 400, TPOT: 20, Healthy: true})
	}
	return rows
}
func archiveSeries(t *testing.T, s *control.Service, a control.Identity, c fleet.Cluster) {
	t.Helper()
	err := store.Update(t.Context(), s.DB, func(tx *store.Tx) error {
		all := c.History
		for i := range all {
			c.History = all[:i+1]
			if err := Archive(tx, platform.Domain(a), c); err != nil {
				return err
			}
		}
		tx.Put("fleet/"+platform.Domain(a)+c.ID, c)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestHistoryTimeBucketsDeduplicateAndExpire(t *testing.T) {
	s, a, _ := fixture(t)
	now := int64(1800000190)
	s.Now = func() time.Time { return time.Unix(now, 0) }
	c := cluster()
	c.History = measurements()
	c.History[4].TTFT = 700
	archiveSeries(t, s, a, c)
	archiveSeries(t, s, a, c)
	h, err := history(t.Context(), s, a, c.ID, 1)
	if err != nil || h.Count != 20 || h.Good != 19 || len(h.Series) != 4 || h.Series[0].RPS != 105 || h.Series[0].TTFT != 700 {
		t.Fatal(h, err)
	}
	now += 8 * 86400
	h, err = history(t.Context(), s, a, c.ID, 168)
	if err != nil || h.Count != 0 {
		t.Fatal(h, err)
	}
	a.Scope = "other"
	_, err = history(t.Context(), s, a, c.ID, 1)
	if !errors.Is(err, store.Missing) {
		t.Fatal(err)
	}
}

func TestForecastRejectsInsufficientStaleAndGappedData(t *testing.T) {
	c := cluster()
	now := int64(1800000190)
	for _, change := range []func(){
		func() { c.History = c.History[10:] },
		func() { c.History[13].Healthy = false },
		func() { c.History[14].GPUs = 4 },
		func() { c.History[12].At -= 90 },
		func() { c.State = "DRAINING" },
	} {
		c = cluster()
		c.History = measurements()
		change()
		if got := project(c, now, 120); got.State != "UNKNOWN" || got.Estimate != nil {
			t.Fatal(got)
		}
	}
	c = cluster()
	c.History = measurements()
	if got := project(c, now+fleet.Freshness, 120); got.Estimate != nil {
		t.Fatal(got)
	}
	if got := project(c, now, 3600); got.Estimate != nil {
		t.Fatal(got)
	}
}
func TestResourceForecastHoldsOutLastWindows(t *testing.T) {
	c := cluster()
	c.History = measurements()
	got := project(c, 1800000190, 120)
	v := got.Estimate
	if v == nil || v.RPS != 162 || v.ErrorRPS != 0 || v.Util != 91 || v.ExhaustSec == nil || *v.ExhaustSec != 60 || v.AddGPUs < 1 || got.Holdout != 4 {
		t.Fatal(got, v)
	}
	c.History[18].RPS += 30
	if v := project(c, 1800000190, 120).Estimate; v == nil || v.ErrorRPS != 30 {
		t.Fatal(v)
	}
}

func TestLongerForecastConsumesArchivedMinutesOnlyWhenContinuous(t *testing.T) {
	s, a, _ := fixture(t)
	c := cluster()
	for i := int64(0); i <= 240; i++ {
		c.History = append(c.History, fleet.Sample{At: 1800000000 + i*5, GPUs: 8, Util: 70, KV: 25, RPS: 100, Healthy: true})
	}
	archiveSeries(t, s, a, c)
	now := c.Latest().At
	c.History = c.History[len(c.History)-60:]
	proj, err := predictions(t.Context(), s, a, []fleet.Cluster{c}, now, 900)
	if err != nil || len(proj) != 1 || proj[0].Estimate == nil || proj[0].Estimate.RPS != 100 || proj[0].Samples != 21 || proj[0].StepSec != 60 {
		t.Fatal(proj, err)
	}
	c.Changed = now - 30
	proj, err = predictions(t.Context(), s, a, []fleet.Cluster{c}, now, 900)
	if err != nil || proj[0].Estimate != nil {
		t.Fatal(proj, err)
	}
}

func TestTelemetryAndCostAreCommittedWithHeartbeat(t *testing.T) {
	s, a, _ := fixture(t)
	c := cluster()
	archiveSeries(t, s, a, c)
	s.Archive = Archive
	s.Now = func() time.Time { return time.Unix(1800000010, 0) }
	obs := fleet.Actor{Domain: platform.Domain(a), Subject: c.Source, Role: "observer"}
	if _, err := s.Fleet().Report(t.Context(), obs, fleet.Report{ID: c.ID, Version: 1, RequestID: "first", Sample: measurements()[0]}); err != nil {
		t.Fatal(err)
	}
	row := fleet.Report{ID: c.ID, Version: 1, RequestID: "report", Sample: measurements()[1]}
	if _, err := s.Fleet().Report(t.Context(), obs, row); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Fleet().Report(t.Context(), obs, row); err != nil {
		t.Fatal(err)
	}
	h, err := history(t.Context(), s, a, c.ID, 1)
	if err != nil || h.Count != 2 {
		t.Fatal(h, err)
	}
	bill, err := costs(t.Context(), s, a, 1)
	if err != nil || bill.Clusters[0].GPUSeconds != 80 {
		t.Fatal(bill, err)
	}
}

func TestForecastDoesNotInferCapacityWithoutThresholds(t *testing.T) {
	c := cluster()
	c.History = measurements()
	c.Rules.KV = 0
	p := project(c, c.Latest().At, 60)
	if p.Estimate != nil || p.State != "UNKNOWN" {
		t.Fatal("missing threshold must suppress estimate", p)
	}
}
