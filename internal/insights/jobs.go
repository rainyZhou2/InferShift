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

const maxPending = 32
const queue = "experiment-ready"

type Job struct {
	Releases                                      []Release `json:",omitempty"`
	ReportHash                                    string    `json:",omitempty"`
	Review                                        *Review   `json:",omitempty"`
	InputHash                                     string
	ID, Requester, State, Failure, Workload, Code string
	Created, Started, Finished, Version, Attempt  int64
	Completed, Total                              int
	Manifest                                      control.Manifest
}

type Detail struct {
	Job
	Input  simulation.Experiment
	Report *simulation.Comparison
}

type Cancel struct {
	RequestID string
	Version   int64
}

type receipt[T any] struct {
	Hash   string
	Result T
}

func once[T any](ctx context.Context, s *control.Service, a control.Identity, kind, id string, payload any, fn func(*store.Tx) (T, error)) (T, error) {
	var out T
	if !model.ID.MatchString(id) {
		return out, model.Fail(400, "invalid-id")
	}
	key := "insight-receipts/" + platform.Domain(a) + kind + "/" + id
	hash := model.Hash([]any{a.Subject, payload})
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var existing receipt[T]
		if err := tx.Read(key, &existing); err == nil {
			if existing.Hash != hash {
				return model.Fail(409, "idempotency-conflict")
			}
			out = existing.Result
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		v, err := fn(tx)
		if err != nil {
			return err
		}
		out = v
		tx.Put(key, receipt[T]{hash, v})
		return nil
	})
	return out, err
}

func canRun(a control.Identity) bool {
	return slices.Contains([]string{"sre", "operator", "automation"}, a.Role)
}

func save(tx *store.Tx, key string, j Job) {
	domain := strings.TrimSuffix(key, j.ID)
	tx.Put("experiments/"+key, j)
	tx.Put(fmt.Sprintf("experiment-index/%s%016d/%s", domain, model.MaxInt-j.Created, j.ID), j)
}

func submit(ctx context.Context, s *control.Service, a control.Identity, x simulation.Experiment) (Job, error) {
	if !canRun(a) {
		return Job{}, model.Fail(403, "forbidden")
	}
	domain := platform.Domain(a)
	return once(ctx, s, a, "submit", x.RequestID, x, func(tx *store.Tx) (Job, error) {
		var count int
		k := "experiment-count/" + a.Tenant
		if err := tx.Read(k, &count); err != nil && !errors.Is(err, store.Missing) {
			return Job{}, err
		}
		if count >= maxPending {
			return Job{}, model.Fail(429, "queue-full")
		}
		var manifest control.Manifest
		var b planner.Bundle
		var err error
		if x.Candidate != nil {
			manifest, b, _, err = candidateInputs(ctx, s, a, x)
		} else {
			if err := tx.Read("current/"+domain, &manifest); err != nil {
				return Job{}, err
			}
			b, err = s.Inputs(ctx, plan(domain, a.Scope, manifest))
		}
		if err != nil {
			return Job{}, err
		}
		if !b.Binds(plan(domain, a.Scope, manifest).Request) {
			return Job{}, model.Fail(503, "incomplete-catalog")
		}
		if err := x.Validate(b); err != nil {
			return Job{}, err
		}
		j := Job{ID: x.RequestID, InputHash: model.Hash(x), Version: 1, Requester: a.Subject, State: "QUEUED", Manifest: manifest, Failure: x.Failure, Created: s.Now().Unix(), Workload: x.Workload, Total: x.Runs(b)}
		key := domain + j.ID
		tx.Put(k, count+1)
		tx.Put(queue+"/"+key, true)
		tx.Put("experiment-spec/"+key, x)
		save(tx, key, j)
		return j, nil
	})
}

func plan(domain, scope string, m control.Manifest) control.Plan {
	return control.Plan{Domain: domain, Request: model.Evaluation{Scope: scope, Snapshot: m.Snapshot, Policy: m.Policy, Calibration: m.Calibration}}
}

func recent(ctx context.Context, s *control.Service, a control.Identity) ([]Job, error) {
	keys, err := s.DB.Scan(ctx, "experiment-index/"+platform.Domain(a), "", 50)
	if err != nil {
		return nil, err
	}
	rows, err := store.Many[Job](ctx, s.DB, "", keys)
	if err != nil {
		return nil, err
	}
	out := make([]Job, 0, len(keys))
	for _, k := range keys {
		if v, ok := rows[k]; ok {
			out = append(out, v)
		}
	}
	return out, nil
}

func detail(ctx context.Context, s *control.Service, a control.Identity, id string) (Detail, error) {
	key := platform.Domain(a) + id
	var out Detail
	var err error
	if out.Job, err = store.Get[Job](ctx, s.DB, "experiments/"+key); err != nil {
		return out, err
	}
	if out.Input, err = store.Get[simulation.Experiment](ctx, s.DB, "experiment-spec/"+key); err != nil {
		return out, err
	}
	if model.Hash(out.Input) != out.InputHash {
		return Detail{}, model.Fail(503, "input-mismatch")
	}
	if out.State == "SUCCEEDED" {
		report, err := store.Get[simulation.Comparison](ctx, s.DB, "experiment-report/"+key)
		if err != nil {
			return out, err
		}
		if out.ReportHash != "" && model.Hash(report) != out.ReportHash {
			return Detail{}, model.Fail(503, "report-mismatch")
		}
		out.Report = &report
	}
	return out, nil
}

func finish(tx *store.Tx, key string, j *Job, state string, now int64) error {
	tenant, _, _ := strings.Cut(key, "/")
	k := "experiment-count/" + tenant
	var count int
	if err := tx.Read(k, &count); err != nil {
		return err
	}
	if count < 1 {
		return store.Conflict
	}
	j.Version++
	j.Finished = now
	j.State = state
	save(tx, key, *j)
	tx.Put(k, count-1)
	tx.Delete(queue + "/" + key)
	return nil
}

func cancelJob(ctx context.Context, s *control.Service, a control.Identity, id string, c Cancel) (Job, error) {
	if !canRun(a) {
		return Job{}, model.Fail(403, "forbidden")
	}
	key := platform.Domain(a) + id
	return once(ctx, s, a, "cancel", c.RequestID, []any{id, c}, func(tx *store.Tx) (Job, error) {
		var j Job
		if err := tx.Read("experiments/"+key, &j); err != nil {
			return Job{}, err
		}
		if a.Subject != j.Requester && a.Role != "sre" && a.Role != "operator" {
			return Job{}, model.Fail(403, "forbidden")
		}
		if c.Version != j.Version {
			return Job{}, model.Fail(412, "stale-version")
		}
		if j.State != "QUEUED" && j.State != "RUNNING" {
			return Job{}, model.Fail(409, "invalid-state")
		}
		err := finish(tx, key, &j, "CANCELLED", s.Now().Unix())
		return j, err
	})
}

func claim(ctx context.Context, s *control.Service, key string) (Job, error) {
	var j Job
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		if err := tx.Read("experiments/"+key, &j); err != nil {
			return err
		}
		if j.State != "QUEUED" && j.State != "RUNNING" {
			return nil
		}
		if j.Attempt >= 3 {
			j.Code = "worker-interrupted"
			return finish(tx, key, &j, "FAILED", s.Now().Unix())
		}
		j.Attempt++
		j.Version++
		j.State = "RUNNING"
		j.Started = s.Now().Unix()
		j.Completed = 0
		save(tx, key, j)
		return nil
	})
	return j, err
}

func update(ctx context.Context, s *control.Service, key string, attempt int64, fn func(*store.Tx, *Job) error) error {
	return store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var j Job
		if err := tx.Read("experiments/"+key, &j); err != nil {
			return err
		}
		if j.State != "RUNNING" || j.Attempt != attempt {
			return context.Canceled
		}
		return fn(tx, &j)
	})
}

func publish(ctx context.Context, s *control.Service, key string, attempt int64, r *simulation.Comparison, code string) error {
	return update(ctx, s, key, attempt, func(tx *store.Tx, j *Job) error {
		if r == nil {
			j.Code = code
			return finish(tx, key, j, "FAILED", s.Now().Unix())
		}
		tx.Put("experiment-report/"+key, r)
		j.ReportHash = model.Hash(r)
		return finish(tx, key, j, "SUCCEEDED", s.Now().Unix())
	})
}

func runningContext(parent context.Context, s *control.Service, key string, attempt int64) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(parent, 28*time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(400 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				check, stop := context.WithTimeout(ctx, 2*time.Second)
				state, err := store.Get[Job](check, s.DB, "experiments/"+key)
				stop()
				if err != nil || state.State != "RUNNING" || state.Attempt != attempt {
					cancel()
					return
				}
			}
		}
	}()
	return ctx, func() { cancel(); <-done }
}

func compute(ctx context.Context, s *control.Service, key string) error {
	j, err := claim(ctx, s, key)
	if err != nil || j.State != "RUNNING" {
		return err
	}
	domain := strings.TrimSuffix(key, j.ID)
	tenant, tail, _ := strings.Cut(domain, "/")
	p := plan(domain, strings.TrimSuffix(tail, "/"), j.Manifest)
	x, err := store.Get[simulation.Experiment](ctx, s.DB, "experiment-spec/"+key)
	if err != nil {
		return err
	}
	if model.Hash(x) != j.InputHash {
		return publish(ctx, s, key, j.Attempt, nil, "input-mismatch")
	}
	var b planner.Bundle
	var candidate *simulation.Candidate
	if x.Candidate != nil {
		a := control.Identity{Tenant: tenant, Scope: p.Request.Scope}
		_, b, candidate, err = candidateInputs(ctx, s, a, x)
		var fault *model.Fault
		if errors.Is(err, store.Missing) || errors.As(err, &fault) && fault.Status < 500 {
			return publish(ctx, s, key, j.Attempt, nil, "candidate-mismatch")
		}
	} else {
		b, err = s.Inputs(ctx, p)
	}
	if err != nil {
		return err
	}
	if !b.Binds(p.Request) {
		return publish(ctx, s, key, j.Attempt, nil, "incomplete-catalog")
	}
	calc, cancel := runningContext(ctx, s, key, j.Attempt)
	defer cancel()
	progress := func(n int) error {
		return update(calc, s, key, j.Attempt, func(tx *store.Tx, j *Job) error {
			j.Completed = n
			save(tx, key, *j)
			return nil
		})
	}
	var r simulation.Comparison
	if candidate != nil {
		r, err = simulation.CompareCandidate(calc, b, x, candidate, progress)
	} else {
		r, err = simulation.Compare(calc, b, x, progress)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(calc.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
		return nil
	}
	if err != nil {
		var fault *model.Fault
		if errors.Is(err, context.DeadlineExceeded) {
			return publish(ctx, s, key, j.Attempt, nil, "simulation-timeout")
		}
		if errors.As(err, &fault) {
			return publish(ctx, s, key, j.Attempt, nil, fault.Code)
		}
		return err
	}
	if len(model.Canonical(r)) > 900000 {
		return publish(ctx, s, key, j.Attempt, nil, "report-too-large")
	}
	return publish(ctx, s, key, j.Attempt, &r, "")
}

func Run(ctx context.Context, s *control.Service) {
	s.Run(ctx, queue, 2, func(ctx context.Context, key string) error { return compute(ctx, s, key) })
}
