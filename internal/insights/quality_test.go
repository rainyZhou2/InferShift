package insights

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
)

func TestMissingLatencyIsNeverHealthyEvidence(t *testing.T) {
	s, a, _ := fixture(t)
	s.Archive = Archive
	c := cluster()
	archiveSeries(t, s, a, c)
	obs := fleet.Actor{Domain: platform.Domain(a), Role: "observer", Subject: c.Source}
	sample := fleet.Sample{At: s.Now().Unix(), GPUs: 8, Healthy: true, RPS: 100, Peers: []string{}}
	_, err := s.Fleet().Report(t.Context(), obs, fleet.Report{RequestID: model.NewID(), ID: c.ID, Version: 1, Sample: sample})
	if err != nil {
		t.Fatal(err)
	}
	h, err := history(t.Context(), s, a, c.ID, 1)
	if err != nil || h.Good != 0 || h.Eligible != 1 || h.MissingLatency != 1 {
		t.Error(h, err)
	}
	c.History = []fleet.Sample{sample}
	w := httptest.NewRecorder()
	export(w, a, []fleet.Cluster{c}, sample.At)
	if strings.Contains(w.Body.String(), "p99_milliseconds") || !strings.Contains(w.Body.String(), "latency_valid") {
		t.Error(w.Body.String())
	}
}

func TestForecastCannotReportPastCrossingAsObserved(t *testing.T) {
	c := cluster()
	c.History = measurements()
	for i := range c.History {
		c.History[i].Util = 70 + int64(i)
		if i >= 16 {
			c.History[i].Util = 75
		}
	}
	f := project(c, c.Latest().At, 120)
	if f.State != "UNKNOWN" || f.Estimate != nil || f.Reason != "trend-diverged" {
		t.Fatalf("unexpected projection %+v %+v", f, f.Estimate)
	}
	c.History[19].Util = 85
	f = project(c, c.Latest().At, 120)
	if f.Estimate == nil || f.Estimate.ExhaustSec == nil || *f.Estimate.ExhaustSec != 0 {
		t.Fatal(f)
	}
}

func TestLateHeartbeatUsesRateForEntireSampleInterval(t *testing.T) {
	for _, tc := range []struct{ start, end, micros, unpriced int64 }{
		{90, 100, 10, 0}, {90, 110, 20, 0}, {100, 111, 12, 0}, {110, 111, 2, 0}, {70, 79, 0, 9},
	} {
		s, a, _ := fixture(t)
		c := cluster()
		archiveSeries(t, s, a, c)
		sec := int64(80)
		s.Now = func() time.Time { return time.Unix(86400+sec, 0) }
		for i := range 2 {
			_, err := SetRate(t.Context(), s, a, RateChange{RequestID: model.NewID(), Cluster: c.ID, Version: int64(i), MicrosPerGPUHour: int64(i+1) * 3600})
			if err != nil {
				t.Fatal(err)
			}
			sec = 110
		}
		sec++
		c.History = []fleet.Sample{{At: 86400 + tc.start, Healthy: true, GPUs: 1}, {At: 86400 + tc.end, Healthy: true, GPUs: 1}}
		archiveSeries(t, s, a, c)
		bill, err := costs(t.Context(), s, a, 1)
		if err != nil || bill.Micros != tc.micros || bill.Clusters[0].UnpricedGPUSeconds != tc.unpriced {
			t.Errorf("%+v: %+v %v", tc, bill, err)
		}
	}
}

func TestLatencyCoverageCountsSingleTokenWithoutTreatingMissingAsFast(t *testing.T) {
	s, a, _ := fixture(t)
	c := cluster()
	c.History = measurements()[:4]
	c.History[0].TPOT = 0
	c.History[0].Latency = "SINGLE_TOKEN"
	c.History[1].TPOT = 0
	c.History[2].TTFT = 0
	c.History[2].TPOT = 0
	c.History[2].Latency = "MISSING"
	c.History[3].Latency = "MEASURED"
	s.Now = func() time.Time { return time.Unix(c.Latest().At, 0) }
	archiveSeries(t, s, a, c)
	h, err := history(t.Context(), s, a, c.ID, 168)
	if err != nil || h.Eligible != 4 || h.Good != 2 || h.SingleToken != 1 || h.MissingLatency != 2 || h.Measured != 1 || h.Series[0].Good != 2 {
		t.Fatal(h, err)
	}
}

func TestPriceClockRollbackRejected(t *testing.T) {
	s, a, _ := fixture(t)
	c := cluster()
	archiveSeries(t, s, a, c)
	_, err := SetRate(t.Context(), s, a, RateChange{RequestID: "rate1", Cluster: c.ID, MicrosPerGPUHour: 3600})
	if err != nil {
		t.Fatal(err)
	}
	s.Now = func() time.Time { return time.Unix(1799999999, 0) }
	_, err = SetRate(t.Context(), s, a, RateChange{RequestID: "rate2", Cluster: c.ID, Version: 1, MicrosPerGPUHour: 7200})
	checkCode(t, err, "price-clock-regression")
}

func TestForecastRejectsInfluenceOfIsolatedTrainingSpike(t *testing.T) {
	c := cluster()
	c.History = measurements()
	c.History[2].Util = 100
	c.History[2].RPS = 5000
	p := project(c, c.Latest().At, 120)
	if p.Estimate == nil || p.Estimate.RPS != 162 || p.Estimate.Util != 91 || p.Estimate.ExhaustSec == nil || *p.Estimate.ExhaustSec != 60 {
		t.Fatal(p, p.Estimate)
	}
	c.History[19].Util = 77
	p = project(c, c.Latest().At, 120)
	if p.Estimate == nil || p.Estimate.ExhaustSec == nil || *p.Estimate.ExhaustSec != 80 || p.Estimate.ErrorUtil != 2 {
		t.Fatal(p, p.Estimate)
	}
}
