package insights

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

type Point struct {
	Last                                    int64
	Stable                                  bool
	At, Count, Eligible, Good               int64
	Measured, MissingLatency, SingleToken   int64
	GPUs, Util, KV, RPS, TTFT, TPOT, Active int64
}

type hour struct {
	Start, Last int64
	Minutes     []Point
}

type History struct {
	Cluster, Pool                            string
	From, To, StepSec, Count, Eligible, Good int64
	Measured, MissingLatency, SingleToken    int64
	Series                                   []Point
}

func (p *Point) add(v Point) {
	p.Stable = v.Stable && (p.Count == 0 || p.Stable && p.GPUs*v.Count == v.GPUs*p.Count && v.Last-p.Last < fleet.Freshness)
	p.Last = v.Last
	p.Count += v.Count
	p.Eligible += v.Eligible
	p.Good += v.Good
	p.Measured += v.Measured
	p.MissingLatency += v.MissingLatency
	p.SingleToken += v.SingleToken
	p.GPUs += v.GPUs
	p.Util += v.Util
	p.KV += v.KV
	p.RPS += v.RPS
	p.Active += v.Active
	p.TTFT = max(p.TTFT, v.TTFT)
	p.TPOT = max(p.TPOT, v.TPOT)
}

func (p *Point) checkCoverage() {
	if p.Eligible != p.Measured+p.MissingLatency+p.SingleToken {
		// Legacy buckets cannot distinguish zero latency from a missing signal.
		p.MissingLatency, p.Measured, p.SingleToken, p.Good = p.Eligible, 0, 0, 0
	}
}

func (p Point) average() Point {
	for _, n := range []*int64{&p.GPUs, &p.Util, &p.KV, &p.RPS, &p.Active} {
		*n = (*n + p.Count/2) / p.Count
	}
	return p
}

func optional(tx *store.Tx, key string, v any) error {
	if err := tx.Read(key, v); !errors.Is(err, store.Missing) {
		return err
	}
	return nil
}

func historyKey(key string, start int64) string {
	return fmt.Sprintf("metric-hours/%s/%03d", key, start/3600%169)
}

func Archive(tx *store.Tx, domain string, c fleet.Cluster) error {
	m := c.Latest()
	if m.At == 0 {
		return nil
	}
	start := m.At / 3600 * 3600
	key := domain + c.ID
	var h hour
	hk := historyKey(key, start)
	if err := optional(tx, hk, &h); err != nil {
		return err
	}
	if h.Last >= m.At {
		return nil
	}
	if h.Start != start {
		h = hour{Start: start}
	}
	p := Point{Last: m.At, Stable: m.Healthy && !m.Drained, At: m.At / 60 * 60, Count: 1, GPUs: m.GPUs, Util: m.Util, KV: m.KV, RPS: m.RPS, TTFT: m.TTFT, TPOT: m.TPOT, Active: m.Active}
	if !m.Drained && m.RPS > 0 {
		p.Eligible = 1
		switch {
		case !m.LatencyValid():
			p.MissingLatency = 1
		case m.Latency == "SINGLE_TOKEN":
			p.SingleToken = 1
		default:
			p.Measured = 1
		}
		if m.Healthy && m.LatencyValid() && m.TTFT <= c.Rules.TTFT && m.TPOT <= c.Rules.TPOT {
			p.Good = 1
		}
	}
	if n := len(h.Minutes); n > 0 && h.Minutes[n-1].At == p.At {
		h.Minutes[n-1].checkCoverage()
		h.Minutes[n-1].add(p)
	} else {
		h.Minutes = append(h.Minutes, p)
	}
	h.Last = m.At
	tx.Put(hk, h)
	return integrate(tx, key, c)
}

func history(ctx context.Context, s *control.Service, a control.Identity, id string, hours int64) (History, error) {
	if !model.ID.MatchString(id) || !slices.Contains([]int64{1, 6, 24, 168}, hours) {
		return History{}, model.Fail(400, "invalid-range")
	}
	key := platform.Domain(a) + id
	c, err := store.Get[fleet.Cluster](ctx, s.DB, "fleet/"+key)
	if err != nil {
		return History{}, err
	}
	to := s.Now().Unix()
	h := History{Cluster: id, Pool: c.Pool, To: to, StepSec: 60, Series: []Point{}}
	if hours > 24 {
		h.StepSec = 3600
	}
	h.From = (to/h.StepSec+1)*h.StepSec - hours*3600
	keys := []string{}
	for t := h.From / 3600 * 3600; t <= to; t += 3600 {
		keys = append(keys, historyKey(key, t))
	}
	pages, err := store.Many[hour](ctx, s.DB, "", keys)
	if err != nil {
		return History{}, err
	}
	for _, k := range keys {
		page := pages[k]
		sum := Point{At: page.Start}
		for _, p := range page.Minutes {
			if p.At < h.From || p.At > to {
				continue
			}
			p.checkCoverage()
			sum.add(p)
			if h.StepSec == 60 {
				h.Series = append(h.Series, p.average())
			}
		}
		h.Count += sum.Count
		h.Eligible += sum.Eligible
		h.Good += sum.Good
		h.Measured += sum.Measured
		h.MissingLatency += sum.MissingLatency
		h.SingleToken += sum.SingleToken
		if h.StepSec == 3600 && sum.Count > 0 {
			h.Series = append(h.Series, sum.average())
		}
	}
	return h, nil
}
