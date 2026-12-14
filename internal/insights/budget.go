package insights

import (
	"context"
	"errors"
	"slices"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

// A project owns its entire cost tree. Membership is an analytical dimension,
// never an access grant. Each cluster contributes once to each ancestor.
type Center struct {
	ID, Parent  string
	Clusters    []string
	LimitMicros int64
}
type BudgetChange struct {
	RequestID string
	Version   int64
	Centers   []Center
}
type Invoice struct {
	RequestID                                        string
	Version                                          int64
	ID, Cluster                                      string
	Day, ComputeMicros, NetworkMicros, StorageMicros int64
}
type Budget struct {
	Version  int64
	Centers  []Center
	Invoices []Invoice
}
type BudgetRow struct {
	Center
	State                                                                      string
	EstimatedMicros, BilledMicros, ComputeMicros, NetworkMicros, StorageMicros int64
	Incomplete                                                                 bool
}
type Purchase struct {
	Cluster, ForecastHash string
	AddGPUs, HourlyMicros int64
}
type Report struct {
	Tenant, Scope string
	ThroughDay    int64
	Version, Days int64
	Rows          []BudgetRow
	Invoices      []Invoice
	Purchases     []Purchase
	Unallocated   []string
}

func owners(rows []Center) (map[string]int, error) {
	idx := map[string]int{}
	out := map[string]int{}
	bad := model.Fail(400, "invalid-cost-tree")
	if len(rows) > 128 {
		return nil, bad
	}
	for i, v := range rows {
		_, ok := idx[v.ID]
		if ok || !model.ID.MatchString(v.ID) || v.LimitMicros <= 0 || v.LimitMicros > model.MaxInt {
			return nil, bad
		}
		idx[v.ID] = i
		for _, c := range v.Clusters {
			if _, ok := out[c]; ok || !model.ID.MatchString(c) || len(out) >= 8192 {
				return nil, bad
			}
			out[c] = i
		}
	}
	for _, v := range rows {
		for depth := 1; v.Parent != ""; depth++ {
			i, ok := idx[v.Parent]
			if !ok || depth >= 8 {
				return nil, bad
			}
			v = rows[i]
		}
	}
	return out, nil
}
func change(ctx context.Context, s *control.Service, a control.Identity, kind, id string, version int64, x any, fn func(*store.Tx, *Budget) error) (int64, error) {
	if a.Role != "operator" {
		return 0, model.Fail(403, "forbidden")
	}
	k := "financial/" + platform.Domain(a) + "budget"
	return once(ctx, s, a, kind, id, x, func(tx *store.Tx) (int64, error) {
		var b Budget
		if err := optional(tx, k, &b); err != nil {
			return 0, err
		}
		if b.Version != version {
			return 0, model.Fail(412, "stale-version")
		}
		if err := fn(tx, &b); err != nil {
			return 0, err
		}
		b.Version++
		tx.Put(k, b)
		return b.Version, nil
	})
}
func saveBudget(ctx context.Context, s *control.Service, a control.Identity, x BudgetChange) (int64, error) {
	return change(ctx, s, a, "budget", x.RequestID, x.Version, x, func(tx *store.Tx, b *Budget) error {
		ids, err := owners(x.Centers)
		if err != nil {
			return err
		}
		// Prefetch pins fleet membership to one revision and compares the
		// project's generation in the final CAS even for thousands of IDs.
		keys := make([]string, 0, len(ids))
		for id := range ids {
			keys = append(keys, "fleet/"+platform.Domain(a)+id)
		}
		if err := tx.Prefetch(keys); err != nil {
			return err
		}
		for _, key := range keys {
			var c fleet.Cluster
			if err := tx.Read(key, &c); err != nil {
				return err
			}
		}
		b.Centers = x.Centers
		return nil
	})
}
func recordInvoice(ctx context.Context, s *control.Service, a control.Identity, x Invoice) (int64, error) {
	return change(ctx, s, a, "invoice", x.RequestID, x.Version, x, func(tx *store.Tx, b *Budget) error {
		today := s.Now().Unix() / 86400
		if !model.ID.MatchString(x.Cluster) || !model.ID.MatchString(x.ID) || x.Day > today || x.Day <= today-30 || min(x.ComputeMicros, x.NetworkMicros, x.StorageMicros) < 0 || max(x.ComputeMicros, x.NetworkMicros, x.StorageMicros) > model.MaxInt/3 || x.ComputeMicros+x.NetworkMicros+x.StorageMicros == 0 {
			return model.Fail(400, "invalid-invoice")
		}
		var c fleet.Cluster
		if err := tx.Read("fleet/"+platform.Domain(a)+x.Cluster, &c); err != nil {
			return err
		}
		key := "invoice-index/" + platform.Domain(a) + x.ID
		var prev string
		if err := tx.Read(key, &prev); err == nil {
			return model.Fail(409, "duplicate-invoice")
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		b.Invoices = slices.DeleteFunc(b.Invoices, func(v Invoice) bool { return v.Day <= today-30 })
		if len(b.Invoices) >= 8192 {
			return model.Fail(429, "invoice-limit")
		}
		total := x.ComputeMicros + x.NetworkMicros + x.StorageMicros
		for _, v := range b.Invoices {
			amount := v.ComputeMicros + v.NetworkMicros + v.StorageMicros
			if amount > model.MaxInt-total {
				return model.Fail(422, "cost-overflow")
			}
			total += amount
		}
		b.Invoices = append(b.Invoices, x)
		tx.Put(key, model.Hash(x))
		return nil
	})
}
func budgetReport(ctx context.Context, s *control.Service, a control.Identity, days int64) (Report, error) {
	b, err := store.Get[Budget](ctx, s.DB, "financial/"+platform.Domain(a)+"budget")
	if err != nil && !errors.Is(err, store.Missing) {
		return Report{}, err
	}
	now := s.Now().Unix()
	b.Invoices = slices.DeleteFunc(b.Invoices, func(v Invoice) bool { return v.Day <= now/86400-days || v.Day > now/86400 })
	c, err := costs(ctx, s, a, days)
	if err != nil {
		return Report{}, err
	}
	rows, err := s.Fleet().List(ctx, platform.Domain(a))
	if err != nil {
		return Report{}, err
	}
	f, err := predictions(ctx, s, a, rows, now, 300)
	if err != nil {
		return Report{}, err
	}
	r, err := reconcile(b, c, f)
	r.Tenant, r.Scope, r.ThroughDay = a.Tenant, a.Scope, now/86400
	return r, err
}
func reconcile(b Budget, c Costs, f []Forecast) (Report, error) {
	r := Report{Version: b.Version, Days: c.Days, Rows: []BudgetRow{}, Invoices: b.Invoices, Purchases: []Purchase{}, Unallocated: []string{}}
	ids, err := owners(b.Centers)
	if err != nil {
		return r, err
	}
	index := map[string]int{}
	for i, v := range b.Centers {
		index[v.ID] = i
		r.Rows = append(r.Rows, BudgetRow{Center: v})
	}
	chain := func(id string) []int {
		var out []int
		for i, ok := ids[id]; ok; i, ok = index[b.Centers[i].Parent] {
			out = append(out, i)
		}
		return out
	}
	overflow := model.Fail(422, "cost-overflow")
	rates := map[string]int64{}
	measured := make([]bool, len(b.Centers))
	for _, v := range c.Clusters {
		rates[v.Cluster] = v.Rate.MicrosPerGPUHour
		path := chain(v.Cluster)
		if len(path) == 0 {
			r.Unallocated = append(r.Unallocated, v.Cluster)
		}
		for _, i := range path {
			row := &r.Rows[i]
			measured[i] = true
			row.Incomplete = row.Incomplete || v.GPUSeconds == 0 || v.GapSeconds > 0 || v.UnpricedGPUSeconds > 0
			if v.Micros > model.MaxInt-row.EstimatedMicros {
				return r, overflow
			}
			row.EstimatedMicros += v.Micros
		}
	}
	for id := range ids {
		if _, present := rates[id]; !present {
			for _, i := range chain(id) {
				r.Rows[i].Incomplete = true
			}
		}
	}
	for _, v := range b.Invoices {
		if _, allocated := ids[v.Cluster]; !allocated {
			r.Unallocated = append(r.Unallocated, v.Cluster)
		}
		for _, i := range chain(v.Cluster) {
			row := &r.Rows[i]
			for _, amount := range []int64{v.ComputeMicros, v.NetworkMicros, v.StorageMicros} {
				if amount > model.MaxInt-row.BilledMicros {
					return r, overflow
				}
				row.BilledMicros += amount
			}
			row.ComputeMicros += v.ComputeMicros
			row.NetworkMicros += v.NetworkMicros
			row.StorageMicros += v.StorageMicros
		}
	}
	slices.Sort(r.Unallocated)
	r.Unallocated = slices.Compact(r.Unallocated)
	for i := range r.Rows {
		v := &r.Rows[i]
		v.Incomplete = v.Incomplete || !measured[i]
		// Compare independent ledgers. Never add an external compute invoice to GPU metering.
		if v.EstimatedMicros > model.MaxInt-v.NetworkMicros-v.StorageMicros {
			return r, overflow
		}
		bound := max(v.EstimatedMicros, v.ComputeMicros) + v.NetworkMicros + v.StorageMicros
		switch {
		case bound >= v.LimitMicros:
			v.State = "OVER"
		case v.Incomplete:
			v.State = "UNKNOWN"
		case bound*5 >= v.LimitMicros*4:
			v.State = "WARN"
		default:
			v.State = "OK"
		}
	}
	for _, v := range f {
		rate := rates[v.Cluster]
		if v.State != "ADVISORY" || v.Estimate == nil || v.Estimate.AddGPUs <= 0 || rate <= 0 {
			continue
		}
		if v.Estimate.AddGPUs > model.MaxInt/rate {
			return r, overflow
		}
		r.Purchases = append(r.Purchases, Purchase{v.Cluster, v.DataHash, v.Estimate.AddGPUs, v.Estimate.AddGPUs * rate})
	}
	return r, nil
}
