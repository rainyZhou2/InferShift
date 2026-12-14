package insights

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"infershift/internal/control"
	"infershift/internal/model"
)

func TestMeteredWindowChargedOnceAndIsolatedBySource(t *testing.T) {
	s, a, _ := fixture(t)
	ctx := t.Context()
	c := cluster()
	c.History = measurements()[:1]
	archiveSeries(t, s, a, c)
	rate := RateChange{RequestID: "rate", Cluster: c.ID, MicrosPerGPUHour: 3600000}
	if r, err := SetRate(ctx, s, a, rate); err != nil || r.Version != 1 {
		t.Fatal(r, err)
	}
	rate.RequestID = "stale"
	_, err := SetRate(ctx, s, a, rate)
	checkCode(t, err, "stale-version")
	s.Now = func() time.Time { return time.Unix(1800000010, 0) }
	c.History = measurements()[:2]
	archiveSeries(t, s, a, c)
	u := Usage{RequestID: "usage", Cluster: c.ID, Version: 1, Start: 1800000000, End: 1800000010, Models: []Tokens{{"model-a", 80, 20}, {"model-b", 20, 80}}}
	obs := control.Identity{Tenant: a.Tenant, Scope: a.Scope, Role: "observer", Subject: "wrong"}
	_, err = Meter(ctx, s, obs, u)
	checkCode(t, err, "wrong-observer")
	obs.Subject = c.Source
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if _, err := Meter(ctx, s, obs, u); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	u.RequestID = "overlap"
	_, err = Meter(ctx, s, obs, u)
	checkCode(t, err, "window-overlap")
	got, err := costs(ctx, s, a, 1)
	if err != nil || len(got.Clusters) != 1 {
		t.Fatal(got, err)
	}
	v := got.Clusters[0]
	if v.GPUSeconds != 80 || v.IdleGPUSeconds != 32 || v.Micros != 80000 || v.MeteredMicros != 80000 || v.Tokens != 200 || v.MicrosPerMillion == nil || *v.MicrosPerMillion != 400000000 || v.Allocations["model-a"].Micros != 40000 || v.Allocations["model-b"].Micros != 40000 || got.Micros != 80000 {
		t.Fatal(got)
	}
}
func TestMissingPricesAndGapsAreNeverInvoiced(t *testing.T) {
	s, a, _ := fixture(t)
	c := cluster()
	c.History = measurements()[:3]
	c.History[2].At += 200
	s.Now = func() time.Time { return time.Unix(c.Latest().At, 0) }
	archiveSeries(t, s, a, c)
	got, err := costs(t.Context(), s, a, 1)
	if err != nil || len(got.Clusters) != 1 {
		t.Fatal(got, err)
	}
	v := got.Clusters[0]
	if v.GPUSeconds != 80 || v.UnpricedGPUSeconds != 80 || v.GapSeconds != 210 || v.Micros != 0 || v.MicrosPerMillion != nil {
		t.Fatal(v)
	}
}

func TestCostsIncludePricedClustersBeyondFirstPage(t *testing.T) {
	s, a, _ := fixture(t)
	ctx := t.Context()
	for i := 1; i <= 257; i++ {
		c := cluster()
		c.ID = fmt.Sprintf("site-%03d", i)
		c.History = measurements()[:1]
		archiveSeries(t, s, a, c)
		if i == 1 || i == 257 {
			if _, err := SetRate(ctx, s, a, RateChange{RequestID: c.ID, Cluster: c.ID, MicrosPerGPUHour: 3600000}); err != nil {
				t.Fatal(err)
			}
			c.History = measurements()[:2]
			archiveSeries(t, s, a, c)
		}
	}
	s.Now = func() time.Time { return time.Unix(1800000010, 0) }
	bill, err := costs(ctx, s, a, 7)
	if err != nil || len(bill.Clusters) != 257 || bill.Micros != 160000 {
		t.Fatalf("clusters=%d micros=%d err=%v", len(bill.Clusters), bill.Micros, err)
	}
	if last := bill.Clusters[256]; last.Cluster != "site-257" || last.Micros != 80000 {
		t.Fatal(last)
	}
}

func TestMeterReceiptOutlivesRecentIntervals(t *testing.T) {
	s, a, _ := fixture(t)
	ctx := t.Context()
	c := cluster()
	c.History = measurements()[:1]
	archiveSeries(t, s, a, c)
	if _, err := SetRate(ctx, s, a, RateChange{RequestID: "price", Cluster: c.ID, MicrosPerGPUHour: 3600000}); err != nil {
		t.Fatal(err)
	}
	c.History = measurements()[:2]
	s.Now = func() time.Time { return time.Unix(c.Latest().At, 0) }
	archiveSeries(t, s, a, c)
	obs := control.Identity{Tenant: a.Tenant, Scope: a.Scope, Subject: c.Source, Role: "observer"}
	u := Usage{RequestID: "first", Cluster: c.ID, Version: c.Version, Start: 1800000000, End: 1800000010, Models: []Tokens{{"chat", 10, 5}}}
	first, err := Meter(ctx, s, obs, u)
	if err != nil {
		t.Fatal(err)
	}
	for range 60 {
		sample := c.Latest()
		sample.At += 10
		c.History = append(c.History, sample)
	}
	archiveSeries(t, s, a, c)
	if got, err := Meter(ctx, s, obs, u); err != nil || got != first {
		t.Errorf("lost receipt after 61 windows: got=%v err=%v", got, err)
	}
	other := obs
	other.Subject = "someone-else"
	_, err = Meter(ctx, s, other, u)
	checkCode(t, err, "wrong-observer")
	next := u
	next.Start, next.End = c.Latest().At-10, c.Latest().At
	_, err = Meter(ctx, s, obs, next)
	checkCode(t, err, "idempotency-conflict")
	bill, err := costs(ctx, s, a, 1)
	if err != nil || len(bill.Clusters) != 1 || bill.Clusters[0].Tokens != 15 || bill.Clusters[0].MeteredMicros != 80000 {
		t.Fatal(bill, err)
	}
}

func TestMeterRequiresBoundExecutionsAndRejectsReplay(t *testing.T) {
	s, a, _ := fixture(t)
	s.StrictObservations = true
	c := cluster()
	archiveSeries(t, s, a, c)
	ctx := t.Context()
	if _, err := SetRate(ctx, s, a, RateChange{RequestID: "rate", Cluster: c.ID, MicrosPerGPUHour: 3600}); err != nil {
		t.Fatal(err)
	}
	c.History = measurements()[:3]
	s.Now = func() time.Time { return time.Unix(c.Latest().At, 0) }
	archiveSeries(t, s, a, c)
	a.Role, a.Subject = "observer", c.Source
	u := Usage{RequestID: "usage", Cluster: c.ID, Version: 1, Start: 1800000000, End: 1800000010, Models: []Tokens{{"chat", 10, 5}}}
	if _, err := Meter(ctx, s, a, u); err == nil {
		t.Fatal("missing stream accepted")
	}

	u.Streams = []control.StreamRange{{Source: "client", Boot: "a", First: 1, Last: 4}}
	u.SourceDigest = model.Hash("first")
	u.FirstMS, u.LastMS = 1800000000100, 1800000010000
	if _, err := Meter(ctx, s, a, u); err == nil {
		t.Fatal("execution outside interval billed")
	}
	u.LastMS--
	for range 2 {
		if receipt, err := Meter(ctx, s, a, u); err != nil || receipt.Micros != 80 {
			t.Fatal(receipt, err)
		}
	}
	u.Start += 10
	u.End += 10
	u.FirstMS += 10000
	u.LastMS += 10000
	u.RequestID = "next"
	u.SourceDigest = model.Hash("retimed")
	_, err := Meter(ctx, s, a, u)
	checkCode(t, err, "stream-discontinuity")
	u.Streams[0].First, u.Streams[0].Last = 5, 8
	if _, err := Meter(ctx, s, a, u); err != nil {
		t.Fatal(err)
	}
}

func TestRateBoundaryPreservesPricedAndUnallocatedTotal(t *testing.T) {
	s, a, _ := fixture(t)
	ctx := t.Context()
	c := cluster()
	archiveSeries(t, s, a, c)
	for i := range 2 {
		at := int64(1800000000 + i*6)
		s.Now = func() time.Time { return time.Unix(at, 0) }
		if _, err := SetRate(ctx, s, a, RateChange{RequestID: model.NewID(), Cluster: c.ID, Version: int64(i), MicrosPerGPUHour: int64(i+1) * 3600}); err != nil {
			t.Fatal(err)
		}
	}
	c.History = measurements()[:2]
	archiveSeries(t, s, a, c)
	s.Now = func() time.Time { return time.Unix(c.Latest().At, 0) }
	obs := control.Identity{Tenant: a.Tenant, Scope: a.Scope, Role: "observer", Subject: c.Source}
	u := Usage{RequestID: "cost", Cluster: c.ID, Version: 1, Start: 1800000000, End: 1800000010, Models: []Tokens{{"chat", 1, 5}}}
	_, err := Meter(ctx, s, obs, u)
	checkCode(t, err, "no-priced-window")
	u.Start += 6
	receipt, err := Meter(ctx, s, obs, u)
	if err != nil || receipt.Micros != 64 {
		t.Fatal(receipt, err)
	}
	summary, err := costs(ctx, s, a, 1)
	if err != nil || summary.Micros != 112 || summary.Clusters[0].MeteredMicros != 64 || summary.Clusters[0].Tokens != 6 {
		t.Fatal(summary, err)
	}
}
