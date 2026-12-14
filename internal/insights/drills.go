package insights

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/platform"
	"infershift/internal/simulation"
	"infershift/internal/store"
)

const drillQueue = "drill-ready"

type DrillSpec struct {
	RequestID, Snapshot, Class string
	Domains                    []string
	RPS, ThresholdBPS          int64
}
type Drill struct {
	DrillSpec
	Manifest         control.Manifest
	Requester, State string
	Created, Version int64
	Digests          []string
}
type Trial struct {
	Domain, Verdict string
	Error           string             `json:",omitempty"`
	Result          *simulation.Result `json:",omitempty"`
}
type DrillDetail struct {
	Drill
	Records []Trial
}

func saveDrill(tx *store.Tx, key string, d Drill) {
	tx.Put("drill/"+key, d)
	tx.Put(fmt.Sprintf("drill-index/%s%016d/%s", strings.TrimSuffix(key, d.RequestID), model.MaxInt-d.Created, d.RequestID), d)
}
func startDrill(ctx context.Context, s *control.Service, a control.Identity, x DrillSpec) (Drill, error) {
	if !canRun(a) {
		return Drill{}, model.Fail(403, "forbidden")
	}
	domain := platform.Domain(a)
	return once(ctx, s, a, "drill", x.RequestID, x, func(tx *store.Tx) (Drill, error) {
		bad := model.Fail(400, "invalid-drill")
		if len(x.Domains) == 0 || len(x.Domains) > 32 || x.RPS < 1 || x.RPS > 666 || x.ThresholdBPS < 100 || x.ThresholdBPS > 10000 {
			return Drill{}, bad
		}
		var m control.Manifest
		if err := tx.Read("current/"+domain, &m); err != nil {
			return Drill{}, err
		}
		if x.Snapshot != m.Snapshot {
			return Drill{}, model.Fail(409, "snapshot-mismatch")
		}
		p := plan(domain, a.Scope, m)
		b, err := s.Inputs(ctx, p)
		if err != nil {
			return Drill{}, err
		}
		if !b.Binds(p.Request) || !slices.ContainsFunc(b.Policy.Classes, func(c planner.Class) bool {
			return c.Name == x.Class && (c.Session == "new" || c.Session == "replayable")
		}) {
			return Drill{}, bad
		}
		for i, v := range x.Domains {
			if _, ok := b.Snapshot.Graph[v]; !ok || slices.Contains(x.Domains[:i], v) {
				return Drill{}, bad
			}
		}
		var n int
		if err := optional(tx, "drill-count/"+a.Tenant, &n); err != nil {
			return Drill{}, err
		}
		if n >= 8 {
			return Drill{}, model.Fail(429, "queue-full")
		}
		d := Drill{DrillSpec: x, Manifest: m, Requester: a.Subject, State: "QUEUED", Created: s.Now().Unix(), Version: 1, Digests: []string{}}
		key := domain + x.RequestID
		saveDrill(tx, key, d)
		tx.Put(drillQueue+"/"+key, true)
		tx.Put("drill-count/"+a.Tenant, n+1)
		return d, nil
	})
}
func finishDrill(tx *store.Tx, key string, d Drill) error {
	tenant, _, _ := strings.Cut(key, "/")
	var n int
	if err := tx.Read("drill-count/"+tenant, &n); err != nil {
		return err
	}
	if n < 1 {
		return store.Conflict
	}
	tx.Put("drill-count/"+tenant, n-1)
	tx.Delete(drillQueue + "/" + key)
	saveDrill(tx, key, d)
	return nil
}
func (d Drill) pending() bool { return d.State == "QUEUED" || d.State == "RUNNING" }
func stopDrill(ctx context.Context, s *control.Service, a control.Identity, id string, x Cancel) (Drill, error) {
	if !canRun(a) {
		return Drill{}, model.Fail(403, "forbidden")
	}
	key := platform.Domain(a) + id
	return once(ctx, s, a, "stop-drill", x.RequestID, []any{id, x}, func(tx *store.Tx) (Drill, error) {
		var d Drill
		if err := tx.Read("drill/"+key, &d); err != nil {
			return d, err
		}
		if a.Subject != d.Requester && a.Role != "operator" && a.Role != "sre" {
			return d, model.Fail(403, "forbidden")
		}
		if !d.pending() || d.Version != x.Version {
			return d, model.Fail(412, "stale-version")
		}
		d.Version++
		d.State = "STOPPED"
		return d, finishDrill(tx, key, d)
	})
}
func recentDrills(ctx context.Context, s *control.Service, a control.Identity) ([]Drill, error) {
	keys, err := s.DB.Scan(ctx, "drill-index/"+platform.Domain(a), "", 50)
	if err != nil {
		return nil, err
	}
	rows, err := store.Many[Drill](ctx, s.DB, "", keys)
	if err != nil {
		return nil, err
	}
	out := []Drill{}
	for _, k := range keys {
		if d, ok := rows[k]; ok {
			out = append(out, d)
		}
	}
	return out, nil
}
func readDrill(ctx context.Context, s *control.Service, a control.Identity, id string) (DrillDetail, error) {
	key := platform.Domain(a) + id
	d, err := store.Get[Drill](ctx, s.DB, "drill/"+key)
	if err != nil {
		return DrillDetail{}, err
	}
	rows, err := store.Many[Trial](ctx, s.DB, "drill-result/"+key+"/", d.Digests)
	if err != nil {
		return DrillDetail{}, err
	}
	out := DrillDetail{d, []Trial{}}
	for _, hash := range d.Digests {
		v, ok := rows[hash]
		if !ok || model.Hash(v) != hash {
			return DrillDetail{}, model.Fail(503, "report-mismatch")
		}
		out.Records = append(out.Records, v)
	}
	return out, nil
}
func runTrial(ctx context.Context, b planner.Bundle, d Drill) Trial {
	domain := d.Domains[len(d.Digests)]
	v := Trial{Domain: domain, Verdict: "UNKNOWN"}
	spec := simulation.Scenario{RequestID: model.Hash([]string{d.RequestID, domain})[7:55], Class: d.Class, Failure: domain, Snapshot: d.Snapshot, RPS: d.RPS, Seconds: 30, FailureSec: 8, DownSec: 10, Retries: 1, DeadlineMS: 9000, Seed: 42, Trace: []simulation.Arrival{}}
	result, err := simulation.Run(ctx, b, spec)
	if err != nil {
		v.Error = "simulation-timeout"
		var fault *model.Fault
		if errors.As(err, &fault) {
			v.Error = fault.Code
		}
		return v
	}
	v.Result = &result
	if result.State == "UNKNOWN" || result.Predicted.Logical == 0 || result.Cold.Logical == 0 {
		return v
	}
	v.Verdict = "PASS"
	for _, m := range []simulation.Metrics{result.Predicted, result.Cold} {
		if m.Good*10000 < m.Logical*d.ThresholdBPS {
			v.Verdict = "FAIL"
		}
	}
	return v
}
func advanceDrill(ctx context.Context, s *control.Service, key string) error {
	d, err := store.Get[Drill](ctx, s.DB, "drill/"+key)
	if err != nil || !d.pending() {
		return err
	}
	domain := strings.TrimSuffix(key, d.RequestID)
	_, scope, _ := strings.Cut(strings.TrimSuffix(domain, "/"), "/")
	p := plan(domain, scope, d.Manifest)
	b, err := s.Inputs(ctx, p)
	if err != nil && !errors.Is(err, store.Missing) {
		return err
	}
	if len(d.Digests) >= len(d.Domains) {
		return store.Conflict
	}
	v := Trial{Domain: d.Domains[len(d.Digests)], Verdict: "UNKNOWN", Error: "input-mismatch"}
	if err == nil && b.Binds(p.Request) {
		calc, cancel := context.WithTimeout(ctx, 25*time.Second)
		v = runTrial(calc, b, d)
		cancel()
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	hash := model.Hash(v)
	// Only the worker still holding the next position can append this immutable result.
	return store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var live Drill
		if err := tx.Read("drill/"+key, &live); err != nil {
			return err
		}
		if !live.pending() || live.Version != d.Version {
			return nil
		}
		tx.Put("drill-result/"+key+"/"+hash, v)
		live.Version++
		live.Digests = append(live.Digests, hash)
		if len(live.Digests) == len(live.Domains) {
			live.State = "DONE"
			return finishDrill(tx, key, live)
		}
		live.State = "RUNNING"
		saveDrill(tx, key, live)
		return nil
	})
}
func RunDrills(ctx context.Context, s *control.Service) {
	s.Run(ctx, drillQueue, 2, func(ctx context.Context, key string) error { return advanceDrill(ctx, s, key) })
}
