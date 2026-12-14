package control

import (
	"context"
	"errors"
	"fmt"
	"slices"

	registry "infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/simulation"
	"infershift/internal/store"
)

func (a Identity) FleetActor() registry.Actor {
	return registry.Actor{Domain: a.domain(), Role: a.Role, Subject: a.Subject}
}
func (s *Service) Fleet() registry.Service {
	return registry.Service{DB: s.DB, Now: s.Now, Notify: s.Notify, Archive: s.Archive}
}

type Summary struct {
	ID, RequestID, Mode, State, Requester string
	Created, Demand, Version              int64
	TelemetryUntil                        int64 `json:",omitempty"`
}

func (p Plan) summaryKey() string {
	return fmt.Sprintf("recent/%s%016d/%s", p.Domain, model.MaxInt-p.Created, p.ID)
}
func (p Plan) summary() Summary {
	return Summary{p.ID, p.Request.RequestID, p.Request.Mode, p.State, p.Requester, p.Created, p.Request.Demand, p.Version, p.TelemetryUntil()}
}

type Catalog struct {
	AtomicShards        bool `json:",omitempty"`
	Manifest            Manifest
	Graph               map[string][]string
	Pools               []planner.Pool
	Classes             []planner.Class
	AsOf, Until, Demand int64
	Guarded             bool
}
type ClusterView struct {
	registry.Cluster
	CanActivate, DrainConfirmed bool
}

type Console struct {
	User              Identity
	Now, Freshness    int64
	Environment, Next string
	Clusters          []ClusterView
	Plans             []Summary
	Catalog           *Catalog
}

func (s *Service) Current(ctx context.Context, a Identity) (Manifest, planner.Bundle, error) {
	m, err := store.Get[Manifest](ctx, s.DB, "current/"+a.domain())
	if err != nil {
		return m, planner.Bundle{}, err
	}
	e := model.Evaluation{Scope: a.Scope, Snapshot: m.Snapshot, Calibration: m.Calibration, Policy: m.Policy}
	b, err := s.Inputs(ctx, Plan{Domain: a.domain(), Request: e})
	if err != nil || !b.Binds(e) {
		return m, b, model.Fail(503, "incomplete-catalog")
	}
	return m, b, nil
}
func (s *Service) Overview(ctx context.Context, a Identity) (Console, error) {
	out := Console{User: a, Now: s.Now().Unix(), Freshness: registry.Freshness, Plans: []Summary{}, Environment: "control"}
	clusters, next, err := s.Fleet().Page(ctx, a.domain(), "", 128)
	out.Next = next
	if err != nil {
		return out, err
	}
	out.Clusters = make([]ClusterView, 0, len(clusters))
	out.Now = s.Now().Unix()
	for _, c := range clusters {
		out.Clusters = append(out.Clusters, ClusterView{c, c.CanActivate(out.Now), c.DrainConfirmed(out.Now)})
	}
	keys, err := s.DB.Scan(ctx, "recent/"+a.domain(), "", 50)
	if err != nil {
		return out, err
	}
	plans, err := store.Many[Summary](ctx, s.DB, "", keys)
	if err != nil {
		return out, err
	}
	for _, k := range keys {
		out.Plans = append(out.Plans, plans[k])
	}
	held, err := s.reservations(ctx, a)
	if err != nil {
		return out, err
	}
	for i, v := range out.Plans {
		if newer, ok := held[v.ID]; ok && newer.Version > v.Version {
			out.Plans[i] = newer
		}
		delete(held, v.ID)
	}
	for _, v := range held {
		out.Plans = append(out.Plans, v)
	}
	slices.SortFunc(out.Plans, orderPlans)
	m, b, err := s.Current(ctx, a)
	if errors.Is(err, store.Missing) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	c := &Catalog{AtomicShards: s.supportsAtomic(b), Manifest: m, Graph: b.Snapshot.Graph, Pools: b.Snapshot.Pools, Classes: b.Policy.Classes, AsOf: b.Snapshot.AsOf, Until: b.Until(), Guarded: s.Guarded && b.Policy.Guarded}
	for i := range c.Pools {
		c.Pools[i].Prefix = nil
	}
	for _, group := range c.Classes {
		c.Demand += group.Demand
	}
	out.Catalog = c
	return out, nil
}

type runRecord struct {
	Hash   string
	Result simulation.Result
}

func (s *Service) Simulate(ctx context.Context, a Identity, scenario simulation.Scenario) (simulation.Result, error) {
	var result simulation.Result
	if !slices.Contains([]string{"operator", "sre", "automation"}, a.Role) {
		return result, model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(scenario.RequestID) {
		return result, model.Fail(400, "invalid-id")
	}
	key := "simulations/" + a.domain() + scenario.RequestID
	hash := model.Hash([]any{a.Subject, scenario})
	get := func(row runRecord) (simulation.Result, error) {
		if row.Hash != hash {
			return simulation.Result{}, model.Fail(409, "idempotency-conflict")
		}
		return row.Result, nil
	}
	if row, err := store.Get[runRecord](ctx, s.DB, key); err == nil {
		return get(row)
	} else if !errors.Is(err, store.Missing) {
		return result, err
	}
	_, b, err := s.Current(ctx, a)
	if err != nil {
		return result, err
	}
	result, err = simulation.Run(ctx, b, scenario)
	if err != nil {
		return result, err
	}
	err = store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var existing runRecord
		if err := tx.Read(key, &existing); err == nil {
			var check error
			result, check = get(existing)
			return check
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		tx.Put(key, runRecord{hash, result})
		return nil
	})
	return result, err
}
