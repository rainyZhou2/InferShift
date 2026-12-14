package insights

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"slices"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

type RateChange struct {
	RequestID, Cluster        string
	Version, MicrosPerGPUHour int64
}
type Rate struct {
	Version, Effective, MicrosPerGPUHour int64
}
type Tokens struct {
	Model         string
	Input, Output int64
}
type Usage struct {
	Streams             []control.StreamRange `json:",omitempty"`
	SourceDigest        string                `json:",omitempty"`
	FirstMS, LastMS     int64                 `json:",omitempty"`
	RequestID, Cluster  string
	Version, Start, End int64
	Models              []Tokens
}
type Allocation struct{ Input, Output, Micros int64 }
type Totals struct {
	GPUSeconds, UnpricedGPUSeconds, GapSeconds, IdleHundredths int64
	Micros, MeteredMicros, Tokens                              int64
	Allocations                                                map[string]Allocation
}
type ClusterCost struct {
	Totals
	Cluster, Advice  string
	Rate             Rate
	IdleGPUSeconds   int64
	MicrosPerMillion *int64
}
type Costs struct {
	Scope, Currency string
	Days, Micros    int64
	Clusters        []ClusterCost
}
type ledgerDay struct {
	Day, Last int64
	Totals
}
type interval struct {
	Day                int64 `json:",omitempty"`
	Start, End, Micros int64
	ID, Hash           string
}

func SetRate(ctx context.Context, s *control.Service, a control.Identity, x RateChange) (Rate, error) {
	if a.Role != "operator" {
		return Rate{}, model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(x.Cluster) || x.MicrosPerGPUHour < 1 || x.MicrosPerGPUHour > 1e9 {
		return Rate{}, model.Fail(400, "invalid-price")
	}
	key := platform.Domain(a) + x.Cluster
	return once(ctx, s, a, "rate", x.RequestID, x, func(tx *store.Tx) (Rate, error) {
		var c fleet.Cluster
		if err := tx.Read("fleet/"+key, &c); err != nil {
			return Rate{}, err
		}
		if c.State == "RETIRED" {
			return Rate{}, model.Fail(409, "retired")
		}
		var r Rate
		if err := optional(tx, "prices/"+key, &r); err != nil {
			return Rate{}, err
		}
		if r.Version != x.Version {
			return Rate{}, model.Fail(412, "stale-version")
		}
		now := s.Now().Unix()
		if r.Effective > now {
			return Rate{}, model.Fail(409, "price-clock-regression")
		}
		if r.Version != 0 && r.Effective < now {
			var prior []Rate
			if err := optional(tx, "price-history/"+key, &prior); err != nil {
				return Rate{}, err
			}
			// Both the heartbeat delay and the priced interval are shorter than Freshness.
			prior = append(prior, r)
			for len(prior) > 1 && prior[1].Effective <= now-2*fleet.Freshness {
				prior = prior[1:]
			}
			tx.Put("price-history/"+key, prior)
		}
		r = Rate{r.Version + 1, now, x.MicrosPerGPUHour}
		tx.Put("prices/"+key, r)
		return r, nil
	})
}

func pricedIntervals(tx *store.Tx, key string, start, end, gpus int64) ([]interval, int64, error) {
	var current Rate
	if err := optional(tx, "prices/"+key, &current); err != nil {
		return nil, 0, err
	}
	var history []Rate
	if current.Effective > start {
		if err := optional(tx, "price-history/"+key, &history); err != nil {
			return nil, 0, err
		}
	}
	rates := append(history, current)
	covered := int64(0)
	var parts []interval
	remainder := int64(1800)
	for i, rate := range rates {
		from, to := max(rate.Effective, start), end
		if i+1 < len(rates) {
			to = min(to, rates[i+1].Effective)
		}
		if from >= to || rate.Version == 0 {
			continue
		}
		seconds := (to - from) * gpus
		covered += seconds
		amount := seconds*rate.MicrosPerGPUHour + remainder
		remainder = amount % 3600
		parts = append(parts, interval{Start: from, End: to, Micros: amount / 3600, Day: end / 86400})
	}
	return parts, covered, nil
}

func dayKey(key string, day int64) string {
	return fmt.Sprintf("expenses/%s/%02d", key, day%30)
}

func integrate(tx *store.Tx, key string, c fleet.Cluster) error {
	if len(c.History) < 2 {
		return nil
	}
	last := c.Latest()
	prev := c.History[len(c.History)-2]
	day := last.At / 86400
	name := dayKey(key, day)
	var d ledgerDay
	if err := optional(tx, name, &d); err != nil {
		return err
	}
	if d.Last >= last.At {
		return nil
	}
	if d.Day != day {
		d = ledgerDay{Day: day, Totals: Totals{Allocations: map[string]Allocation{}}}
	}
	d.Last = last.At
	sec := last.At - prev.At
	if sec <= 0 {
		return model.Fail(409, "invalid-window")
	}
	if sec >= fleet.Freshness {
		d.GapSeconds += sec
		tx.Put(name, d)
		return nil
	}
	gpu := sec * prev.GPUs
	d.GPUSeconds += gpu
	d.IdleHundredths += gpu * (100 - prev.Util)
	parts, covered, err := pricedIntervals(tx, key, prev.At, last.At, prev.GPUs)
	if err != nil {
		return err
	}
	d.UnpricedGPUSeconds += gpu - covered
	if len(parts) > 0 {
		var pending []interval
		if err := optional(tx, "intervals/"+key, &pending); err != nil {
			return err
		}
		for _, v := range parts {
			if v.Micros > model.MaxInt-d.Micros {
				return model.Fail(422, "cost-overflow")
			}
			d.Micros += v.Micros
		}
		pending = append(pending, parts...)
		tx.Put("intervals/"+key, pending[max(0, len(pending)-60):])
	}
	tx.Put(name, d)
	return nil
}

func proportional(total, part, denom int64) (int64, bool) {
	hi, lo := bits.Mul64(uint64(total), uint64(part))
	if hi >= uint64(denom) {
		return 0, false
	}
	n, _ := bits.Div64(hi, lo, uint64(denom))
	if n > model.MaxInt {
		return 0, false
	}
	return int64(n), true
}

func (u Usage) validate() (int64, error) {
	invalid := model.Fail(400, "invalid-usage")
	if !model.ID.MatchString(u.RequestID) || !model.ID.MatchString(u.Cluster) || u.Start <= 0 || u.End <= u.Start || u.End-u.Start >= fleet.Freshness || len(u.Models) == 0 || len(u.Models) > 32 {
		return 0, invalid
	}
	var total int64
	seen := map[string]bool{}
	for _, v := range u.Models {
		if !model.ID.MatchString(v.Model) || seen[v.Model] || min(v.Input, v.Output) < 0 || max(v.Input, v.Output) > 1e9 || v.Input+v.Output == 0 {
			return 0, invalid
		}
		seen[v.Model] = true
		total += v.Input + v.Output
	}
	if total > 1e9 {
		return 0, invalid
	}
	return total, nil
}

type Metered struct{ End, Micros, Tokens int64 }

func Meter(ctx context.Context, s *control.Service, a control.Identity, u Usage) (Metered, error) {
	if a.Role != "observer" {
		return Metered{}, model.Fail(403, "forbidden")
	}
	total, err := u.validate()
	if err != nil {
		return Metered{}, err
	}
	key := platform.Domain(a) + u.Cluster
	receiptKey := "insight-receipts/" + platform.Domain(a) + "usage/" + u.Cluster + "/" + u.RequestID
	hash := model.Hash([]any{a.Subject, u})
	var out Metered
	err = store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var c fleet.Cluster
		if err := tx.Read("fleet/"+key, &c); err != nil {
			return err
		}
		if c.Source != a.Subject {
			return model.Fail(403, "wrong-observer")
		}
		var prior receipt[Metered]
		if err := tx.Read(receiptKey, &prior); err == nil {
			if prior.Hash != hash {
				return model.Fail(409, "idempotency-conflict")
			}
			out = prior.Result
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		var pending []interval
		if err := optional(tx, "intervals/"+key, &pending); err != nil {
			return err
		}
		var window *interval
		for i, w := range pending {
			if w.ID == u.RequestID {
				if w.Hash != hash {
					return model.Fail(409, "idempotency-conflict")
				}
				out = Metered{u.End, w.Micros, total}
				tx.Put(receiptKey, receipt[Metered]{hash, out})
				return nil
			}
			if w.Start == u.Start && w.End == u.End {
				window = &pending[i]
			}
		}
		if c.Version < u.Version || u.Version < max(1, c.Generation) {
			return model.Fail(412, "stale-version")
		}
		if window == nil || u.Start < c.Changed || u.End > s.Now().Unix() || s.Now().Unix()-u.End >= 3600 {
			return model.Fail(422, "no-priced-window")
		}
		if window.ID != "" {
			return model.Fail(409, "window-overlap")
		}
		if s.StrictObservations || len(u.Streams) > 0 || u.SourceDigest != "" || u.FirstMS != 0 || u.LastMS != 0 {
			if u.FirstMS/1000 < u.Start || u.LastMS < u.FirstMS || u.LastMS/1000 >= u.End || u.LastMS > model.MaxInt {
				return model.Fail(422, "execution-outside-window")
			}
			if err := control.AdvanceStreams(tx, "usage-progress/"+key, u.Streams, u.SourceDigest); err != nil {
				return err
			}
		}
		day := max(window.Day, u.End/86400)
		dk := dayKey(key, day)
		var d ledgerDay
		if err := tx.Read(dk, &d); err != nil {
			return err
		}
		if d.Day != day {
			return model.Fail(409, "expired-window")
		}
		assigned := int64(0)
		for i, v := range u.Models {
			amount, ok := proportional(window.Micros, v.Input+v.Output, total)
			if !ok {
				return model.Fail(422, "cost-overflow")
			}
			if i+1 == len(u.Models) {
				amount = window.Micros - assigned
			}
			assigned += amount
			row := d.Allocations[v.Model]
			d.Allocations[v.Model] = Allocation{row.Input + v.Input, row.Output + v.Output, row.Micros + amount}
		}
		if len(d.Allocations) > 64 {
			return model.Fail(429, "model-limit")
		}
		d.MeteredMicros += assigned
		d.Tokens += total
		window.ID = u.RequestID
		window.Hash = hash
		tx.Put(dk, d)
		tx.Put("intervals/"+key, pending)
		out = Metered{u.End, assigned, total}
		tx.Put(receiptKey, receipt[Metered]{hash, out})
		return nil
	})
	return out, err
}

func (t *Totals) sum(v Totals) error {
	if v.Micros > model.MaxInt-t.Micros || v.Tokens > model.MaxInt-t.Tokens {
		return model.Fail(422, "cost-overflow")
	}
	t.GPUSeconds += v.GPUSeconds
	t.UnpricedGPUSeconds += v.UnpricedGPUSeconds
	t.GapSeconds += v.GapSeconds
	t.IdleHundredths += v.IdleHundredths
	t.Micros += v.Micros
	t.MeteredMicros += v.MeteredMicros
	t.Tokens += v.Tokens
	for k, a := range v.Allocations {
		old := t.Allocations[k]
		t.Allocations[k] = Allocation{old.Input + a.Input, old.Output + a.Output, old.Micros + a.Micros}
	}
	return nil
}

func costs(ctx context.Context, s *control.Service, a control.Identity, days int64) (Costs, error) {
	out := Costs{Scope: a.Scope, Currency: "CNY", Days: days, Clusters: []ClusterCost{}}
	if !slices.Contains([]int64{1, 7, 30}, days) {
		return out, model.Fail(400, "invalid-range")
	}
	domain := platform.Domain(a)
	const pageSize = 128
	day := s.Now().Unix() / 86400
	after := ""
	for {
		clusters, err := s.DB.Scan(ctx, "fleet/"+domain, after, pageSize)
		if err != nil {
			return Costs{}, err
		}
		if len(clusters) > 0 {
			if err := out.addPage(ctx, s.DB, domain, day, clusters); err != nil {
				return Costs{}, err
			}
		}
		if len(clusters) < pageSize {
			return out, nil
		}
		after = clusters[len(clusters)-1]
	}
}

func (out *Costs) addPage(ctx context.Context, db store.Backend, domain string, day int64, clusters []string) error {
	days := out.Days
	keys := make([]string, 0, len(clusters)*int(days))
	ids := make([]string, 0, len(clusters))
	for _, k := range clusters {
		id := k[len("fleet/")+len(domain):]
		ids = append(ids, id)
		for i := range days {
			keys = append(keys, dayKey(domain+id, day-i))
		}
	}
	pages, err := store.Many[ledgerDay](ctx, db, "", keys)
	if err != nil {
		return err
	}
	rates, err := store.Many[Rate](ctx, db, "prices/"+domain, ids)
	if err != nil {
		return err
	}
	for _, id := range ids {
		v := ClusterCost{Cluster: id, Rate: rates[id], Totals: Totals{Allocations: map[string]Allocation{}}}
		for i := range days {
			if row, ok := pages[dayKey(domain+id, day-i)]; ok && row.Day == day-i {
				if err := v.sum(row.Totals); err != nil {
					return err
				}
			}
		}
		v.IdleGPUSeconds = (v.IdleHundredths + 50) / 100
		if v.Tokens > 0 {
			x, ok := proportional(v.MeteredMicros, 1000000, v.Tokens)
			if !ok {
				return model.Fail(422, "cost-overflow")
			}
			v.MicrosPerMillion = &x
		}
		switch {
		case v.GPUSeconds == 0:
			v.Advice = "insufficient-data"
		case v.UnpricedGPUSeconds > 0:
			v.Advice = "set-rate"
		case v.GapSeconds > 0:
			v.Advice = "check-source"
		case v.IdleHundredths >= v.GPUSeconds*40:
			v.Advice = "consolidate-review"
		case v.MeteredMicros < v.Micros:
			v.Advice = "report-tokens"
		default:
			v.Advice = "watch"
		}
		if v.Micros > model.MaxInt-out.Micros {
			return model.Fail(422, "cost-overflow")
		}
		out.Micros += v.Micros
		out.Clusters = append(out.Clusters, v)
	}
	return nil
}
