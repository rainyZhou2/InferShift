package insights

import (
	"context"
	"math"
	"slices"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

type Forecast struct {
	StepSec                          int64
	Cluster, State, Reason, DataHash string
	From, To, HorizonSec             int64
	Samples, Holdout                 int
	ErrorUtil, ErrorKV               int64
	Estimate                         *Estimate
}

type Estimate struct {
	RPS, Util, KV                int64
	ErrorRPS, ErrorUtil, ErrorKV int64
	AddGPUs                      int64
	ExhaustSec                   *int64
	Bottleneck, Advice           string
}

type trend struct {
	intercept, slope float64
	residual         int64
}

func (t trend) predict(x int64) int64 {
	return max(0, int64(math.Round(t.intercept+float64(x)*t.slope)))
}

func median(values []float64) float64 {
	slices.Sort(values)
	n := len(values)
	return (values[(n-1)/2] + values[n/2]) / 2
}

func regression(samples []fleet.Sample, n int, metric func(fleet.Sample) int64) trend {
	origin := samples[len(samples)-1].At
	slopes := make([]float64, 0, n*(n-1)/2)
	for i, s := range samples[:n] {
		for _, earlier := range samples[:i] {
			slopes = append(slopes, float64(metric(s)-metric(earlier))/float64(s.At-earlier.At))
		}
	}
	slope := median(slopes)
	levels := slopes[:n]
	for i, s := range samples[:n] {
		levels[i] = float64(metric(s)) - slope*float64(s.At-origin)
	}
	t := trend{intercept: median(levels), slope: slope}
	for _, s := range samples[n:] {
		diff := t.predict(s.At-origin) - metric(s)
		t.residual = max(t.residual, diff, -diff)
	}
	return t
}

func (t trend) crossing(value, threshold, horizon int64) *int64 {
	sec := int64(0)
	if value < threshold {
		if t.slope <= 0 {
			return nil
		}
		seconds := float64(threshold-value) / t.slope
		if seconds <= 0 || seconds > float64(horizon) {
			return nil
		}
		sec = max(1, int64(math.Ceil(seconds-1e-8)))
	}
	return &sec
}

func project(c fleet.Cluster, now, horizon int64) Forecast {
	f := Forecast{Cluster: c.ID, State: "UNKNOWN", Reason: "insufficient-data", HorizonSec: horizon}
	if c.State != "ACTIVE" || !c.Ready(now) || c.Latest().Drained {
		f.Reason = "stale-or-inactive"
		return f
	}
	if min(c.Rules.Util, c.Rules.KV, c.Rules.TTFT, c.Rules.TPOT) <= 0 || max(c.Rules.Util, c.Rules.KV) > 100 {
		f.Reason = "invalid-thresholds"
		return f
	}
	latest := c.Latest()
	samples := c.History
	for i := len(samples) - 1; i >= 0; i-- {
		v := samples[i]
		if v.At < c.Changed || !v.Healthy || v.Drained || v.GPUs != latest.GPUs || i+1 < len(samples) && (samples[i+1].At-v.At >= fleet.Freshness || samples[i+1].At <= v.At) {
			samples = samples[i+1:]
			break
		}
	}
	f.Samples = len(samples)
	if len(samples) < 12 {
		return f
	}
	f.From, f.To = samples[0].At, latest.At
	if horizon < 1 || horizon > min(3600, 2*(f.To-f.From)) {
		f.Reason = "horizon-too-long"
		return f
	}
	f.DataHash = model.Hash(samples)
	f.Holdout = len(samples) / 5
	n := len(samples) - f.Holdout
	rps := regression(samples, n, func(s fleet.Sample) int64 { return s.RPS })
	util := regression(samples, n, func(s fleet.Sample) int64 { return s.Util })
	kv := regression(samples, n, func(s fleet.Sample) int64 { return s.KV })
	f.ErrorUtil, f.ErrorKV = util.residual, kv.residual
	if latest.Util < c.Rules.Util && latest.KV < c.Rules.KV && (util.intercept >= float64(c.Rules.Util) || kv.intercept >= float64(c.Rules.KV)) {
		f.Reason = "trend-diverged"
		return f
	}
	rps.intercept, util.intercept, kv.intercept = float64(latest.RPS), float64(latest.Util), float64(latest.KV)
	v := &Estimate{RPS: rps.predict(horizon), Util: util.predict(horizon), KV: kv.predict(horizon), ErrorRPS: rps.residual, ErrorUtil: util.residual, ErrorKV: kv.residual, Advice: "watch"}
	gpuAt := util.crossing(latest.Util, c.Rules.Util, horizon)
	kvAt := kv.crossing(latest.KV, c.Rules.KV, horizon)
	if gpuAt != nil {
		v.ExhaustSec = gpuAt
		v.Bottleneck = "GPU"
	}
	if kvAt != nil && (gpuAt == nil || *kvAt < *gpuAt) {
		v.ExhaustSec = kvAt
		v.Bottleneck = "KV"
	}
	scale := max(float64(v.Util+v.ErrorUtil)/float64(c.Rules.Util), float64(v.KV+v.ErrorKV)/float64(c.Rules.KV))
	v.AddGPUs = max(0, int64(math.Ceil(scale*float64(latest.GPUs)))-latest.GPUs)
	if v.AddGPUs > 0 {
		v.Advice = "scale-review"
	} else if latest.TTFT > c.Rules.TTFT || latest.TPOT > c.Rules.TPOT {
		v.Advice = "inspect-latency"
	}
	f.Estimate = v
	f.Reason = ""
	f.State = "ADVISORY"
	return f
}

func predictions(ctx context.Context, s *control.Service, a control.Identity, rows []fleet.Cluster, now, horizon int64) ([]Forecast, error) {
	out := make([]Forecast, len(rows))
	keys := []string{}
	type source struct {
		index             int
		previous, current string
	}
	pending := []source{}
	for i, c := range rows {
		out[i] = project(c, now, horizon)
		if out[i].Reason != "horizon-too-long" {
			continue
		}
		key := platform.Domain(a) + c.ID
		p := source{i, historyKey(key, now-3600), historyKey(key, now)}
		keys = append(keys, p.previous, p.current)
		pending = append(pending, p)
	}
	if len(keys) == 0 {
		return out, nil
	}
	pages, err := store.Many[hour](ctx, s.DB, "", keys)
	if err != nil {
		return nil, err
	}
	for _, p := range pending {
		c := rows[p.index]
		latest := c.Latest()
		c.History = nil
		for _, k := range []string{p.previous, p.current} {
			for _, row := range pages[k].Minutes {
				if row.At <= now-3600 || row.Last > latest.At || row.At < c.Changed {
					continue
				}
				v := row.average()
				c.History = append(c.History, fleet.Sample{At: v.Last, Healthy: v.Stable, RPS: v.RPS, GPUs: v.GPUs, Util: v.Util, KV: v.KV, TTFT: v.TTFT, TPOT: v.TPOT})
			}
		}
		if c.Latest().At != latest.At || len(c.History) < 12 {
			continue
		}
		c.History[len(c.History)-1] = latest
		v := project(c, now, horizon)
		v.StepSec = 60
		out[p.index] = v
	}
	return out, nil
}
