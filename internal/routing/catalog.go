package routing

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/platform"
	"infershift/internal/store"
)

type Live func(context.Context, *control.Service, string) ([]platform.Target, error)

type LivePools func(context.Context, *control.Service, string, []string) ([]platform.Target, error)
type Catalog struct {
	Pools LivePools
	*control.Service
	Live      Live
	Scheduler Scheduler
}

type Change struct {
	RequestID string
	Policy    Policy
}
type Observation struct {
	RequestID, Target string
	Revision          int64
	Signal            Signal
}
type View struct {
	Policy  Policy
	Nodes   []Node
	History []Result
	Quota   platform.Quota
}

type receipt[T any] struct {
	Hash  string
	Value T
}

func once[T any](ctx context.Context, s *control.Service, domain, kind, id, hash string, change func(*store.Tx) (T, error)) (T, error) {
	var out T
	key := "routing/receipt/" + domain + kind + "/" + id
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var old receipt[T]
		if err := tx.Read(key, &old); err == nil {
			if old.Hash != hash {
				return model.Fail(409, "idempotency-conflict")
			}
			out = old.Value
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		val, err := change(tx)
		if err != nil {
			return err
		}
		out = val
		tx.Put(key, receipt[T]{hash, val})
		if kind != "policy" {
			tx.Put(fmt.Sprintf("routing/expiry/%016d/%s", s.Now().Unix()+7*86400, key), true)
		}
		return nil
	})
	return out, err
}

func (c Catalog) Configure(ctx context.Context, a control.Identity, x Change) (Policy, error) {
	if a.Role != "operator" {
		return Policy{}, model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(x.RequestID) || !c.Scheduler.valid(x.Policy) {
		return Policy{}, model.Fail(400, "invalid-routing-policy")
	}
	domain := platform.Domain(a)
	return once(ctx, c.Service, domain, "policy", x.RequestID, model.Hash([]any{a.Subject, x}), func(tx *store.Tx) (Policy, error) {
		p := x.Policy
		var old Policy
		if err := tx.Read("routing/policy/"+domain, &old); err != nil && !errors.Is(err, store.Missing) {
			return p, err
		}
		if old.Version != p.Version {
			return p, model.Fail(412, "stale-version")
		}
		p.Version++
		tx.Put("routing/policy/"+domain, p)
		tx.Put(fmt.Sprintf("routing/audit/%s%016d", domain, p.Version), struct {
			Actor, RequestID string
			At               int64
			Policy           Policy
		}{a.Subject, x.RequestID, c.Now().Unix(), p})
		return p, nil
	})
}

func (c Catalog) Report(ctx context.Context, a control.Identity, x Observation) (Observation, error) {
	if a.Role != "observer" {
		return x, model.Fail(403, "forbidden")
	}
	m := x.Signal
	if !model.ID.MatchString(x.RequestID) || !model.ID.MatchString(x.Target) || x.Revision <= 0 || m.At <= 0 || m.Tokens < 0 || m.Tokens > 1e12 || m.PrefixTokens < 0 || m.PrefixTokens > 1e6 || (m.Prefix == "") != (m.PrefixTokens == 0) || m.Prefix != "" && !model.ID.MatchString(m.Prefix) {
		return x, model.Fail(400, "invalid-routing-signal")
	}
	domain := platform.Domain(a)
	targets, err := c.Live(ctx, c.Service, domain)
	if err != nil {
		return x, err
	}
	return once(ctx, c.Service, domain, "signal", x.RequestID, model.Hash([]any{a.Subject, x}), func(tx *store.Tx) (Observation, error) {
		i := slices.IndexFunc(targets, func(t platform.Target) bool { return t.ID == x.Target && t.Revision == x.Revision })
		if i < 0 {
			return x, model.Fail(412, "stale-version")
		}
		var cluster fleet.Cluster
		if err := tx.Read("fleet/"+domain+targets[i].Cluster, &cluster); err != nil {
			return x, err
		}
		if cluster.Source != a.Subject {
			return x, model.Fail(403, "wrong-observer")
		}
		key := "routing/signal/" + domain + x.Target
		var old Observation
		if err := tx.Read(key, &old); err != nil && !errors.Is(err, store.Missing) {
			return x, err
		}
		now := c.Now().Unix()
		if old.Signal.At >= m.At || now < m.At || now-m.At >= 30 {
			return x, model.Fail(409, "stale-sample")
		}
		tx.Put(key, x)
		return x, nil
	})
}

func (c Catalog) view(ctx context.Context, domain string) (View, error) {
	out := View{Nodes: []Node{}, History: []Result{}, Policy: Policy{Sites: []Site{}}}
	err := store.Update(ctx, c.DB, func(tx *store.Tx) error {
		if err := tx.Read("routing/policy/"+domain, &out.Policy); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		var err error
		out.Quota, err = platform.Limits(tx, domain)
		return err
	})
	if err != nil {
		return out, err
	}
	start := c.Now().Unix()
	targets, err := c.Live(ctx, c.Service, domain)
	if err != nil {
		return out, err
	}
	if len(targets) > 4096 {
		return out, model.Fail(422, "routing-cell-too-large")
	}
	ids := make([]string, 0, len(targets))
	for _, t := range targets {
		ids = append(ids, t.ID)
	}
	signals, err := store.Many[Observation](ctx, c.DB, "routing/signal/"+domain, ids)
	if err != nil {
		return out, err
	}
	clusterIDs := []string{}
	seen := map[string]bool{}
	for _, target := range targets {
		if !seen[target.Cluster] {
			clusterIDs = append(clusterIDs, target.Cluster)
			seen[target.Cluster] = true
		}
	}
	byID, err := store.Many[fleet.Cluster](ctx, c.DB, "fleet/"+domain, clusterIDs)
	if err != nil {
		return out, err
	}
	now := c.Now().Unix()
	for _, t := range targets {
		v := byID[t.Cluster]
		if v.State != "ACTIVE" || !v.Ready(now) || v.Pool != t.Pool || v.Region != t.Zone {
			continue
		}
		m := v.Latest()
		t.Until = min(t.Until, start+10, m.At+fleet.Freshness)
		if t.Until <= now {
			continue
		}
		n := Node{Target: t, SingleToken: m.Latency == "SINGLE_TOKEN" && m.LatencyValid(), Active: m.Active, TTFTms: m.TTFT, TPOTms: m.TPOT, KV: m.KV}
		if signal, ok := signals[t.ID]; ok && signal.Revision == t.Revision {
			n.Signal = signal.Signal
		}
		if len(v.History) >= 6 {
			first := v.History[len(v.History)-6]
			if dt := m.At - first.At; dt > 0 && dt <= 2*fleet.Freshness && first.Healthy {
				n.Predicted = max(0, m.Active+(m.Active-first.Active)*10/dt)
				n.Forecast = true
			}
		}
		out.Nodes = append(out.Nodes, n)
	}
	return out, nil
}

func (c Catalog) preview(ctx context.Context, a control.Identity, q Query, version int64) (Result, error) {
	if !slices.Contains([]string{"operator", "sre", "automation"}, a.Role) {
		return Result{}, model.Fail(403, "forbidden")
	}
	if !q.valid() {
		return Result{}, model.Fail(400, "invalid-routing-query")
	}
	domain := platform.Domain(a)
	v, err := c.view(ctx, domain)
	if err != nil {
		return Result{}, err
	}
	r := c.Scheduler.Schedule(v.Policy, q, v.Nodes, c.Now().Unix())
	if len(r.Paths) > planner.MaxAtomicIngress {
		r.Paths = r.Paths[:planner.MaxAtomicIngress]
	}
	return once(ctx, c.Service, domain, "preview", q.RequestID, model.Hash([]any{a.Subject, q, version}), func(tx *store.Tx) (Result, error) {
		var p Policy
		if err := tx.Read("routing/policy/"+domain, &p); err != nil {
			return r, err
		}
		if p.Version != version || version != v.Policy.Version {
			return r, model.Fail(412, "stale-version")
		}
		index := fmt.Sprintf("routing/history/%s%016d/%s", domain, model.MaxInt-r.At, q.RequestID)
		tx.Put(index, r)
		tx.Put(fmt.Sprintf("routing/expiry/%016d/%s", r.At+7*86400, index), true)
		return r, nil
	})
}

func (c Catalog) inspect(ctx context.Context, domain string) (View, error) {
	v, err := c.view(ctx, domain)
	if err != nil {
		return v, err
	}
	keys, err := c.DB.Scan(ctx, "routing/history/"+domain, "", 20)
	if err != nil {
		return v, err
	}
	records, err := store.Many[Result](ctx, c.DB, "", keys)
	if err != nil {
		return v, err
	}
	for _, k := range keys {
		if r, ok := records[k]; ok {
			v.History = append(v.History, r)
		}
	}
	return v, nil
}

func sweep(ctx context.Context, s *control.Service) error {
	const prefix = "routing/expiry/"
	keys, err := s.DB.Scan(ctx, prefix, "", 48)
	if err != nil || len(keys) == 0 {
		return err
	}
	before := fmt.Sprintf("%016d", s.Now().Unix())
	return store.Update(ctx, s.DB, func(tx *store.Tx) error {
		for _, k := range keys {
			at, key, ok := strings.Cut(strings.TrimPrefix(k, prefix), "/")
			if !ok || at >= before {
				break
			}
			if !strings.HasPrefix(key, "routing/history/") && !strings.HasPrefix(key, "routing/receipt/") {
				return model.Fail(503, "invalid-expiry")
			}
			var due bool
			if err := tx.Read(k, &due); errors.Is(err, store.Missing) {
				continue
			} else if err != nil {
				return err
			}
			if due {
				tx.Delete(k)
				tx.Delete(key)
			}
		}
		return nil
	})
}
func Run(ctx context.Context, s *control.Service) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			job, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			err := sweep(job, s)
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.Warn("routing history retention failed", "error", err)
			}
		}
	}
}
