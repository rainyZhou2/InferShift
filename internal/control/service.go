package control

import (
	"context"
	"errors"
	"fmt"
	"time"

	"infershift/internal/authority"
	registry "infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
)

type Identity struct{ Tenant, Scope, Subject, Role string }

func (a Identity) domain() string { return a.Tenant + "/" + a.Scope + "/" }

type Service struct {
	grantVerifier      authority.GrantVerifier
	DirectoryOwners    map[string]string
	StrictObservations bool
	Queues             *QueueMetrics
	ValidateTargets    func(*store.Tx, string, map[string]map[string]int64, int64) error
	Notify             registry.PublishAlert
	Archive            registry.ArchiveSample
	DB                 store.Backend
	Now                func() time.Time
	Guarded            bool
	Limit              int64
	Trust              int64
	Issuer, KeyID      string
}

type Plan struct {
	SourceCount                                             int                   `json:",omitempty"`
	Previous                                                *planner.PreviousPlan `json:",omitempty"`
	Observed                                                bool                  `json:",omitempty"`
	StateSince, IssuedAt                                    int64                 `json:",omitempty"`
	ID, Domain, Requester, Approver, State, Operation       string
	Request                                                 model.Evaluation
	Decision                                                model.Decision
	Version, Created, Expires, Applied, LastWindow, Windows int64
	Policy                                                  planner.Policy
	Charges, Ceilings                                       map[string]int64
	Config                                                  map[string]string
	Reserved, QuotaTracked                                  bool
	Commands                                                []authority.Payload
}

func (p Plan) key() string { return p.Domain + p.ID }

type Audit struct {
	Time                                                    int64
	Actor, Action, Plan, State, Operation, Digest, Evidence string
}

func (s *Service) save(tx *store.Tx, p *Plan, state, actor, action, evidence string) model.Operation {
	if p.State != state || p.StateSince == 0 {
		p.StateSince = s.Now().Unix()
	}
	if state == "APPLYING" {
		p.IssuedAt = p.StateSince
	}
	p.State = state
	p.track(tx)
	p.Version++
	saveRegionState(tx, *p)
	op := model.Operation{ID: p.Operation, Version: p.Version, State: p.State, Evidence: evidence}
	tx.Put("signal/"+p.Domain+"plans", true)
	tx.Put("plans/"+p.key(), p)
	tx.Put(p.summaryKey(), p.summary())
	if p.Reserved {
		tx.Put("reserved/"+p.key(), p.summary())
	} else if state == "REVOKED" {
		tx.Delete("reserved/" + p.key())
	}
	tx.Put("ops/"+p.Domain+p.Operation, op)
	tx.Put(fmt.Sprintf("audit/%s/%020d", p.key(), p.Version), Audit{s.Now().Unix(), actor, action, p.ID, state, p.Operation, model.Hash(p.Decision), evidence})
	if state == "REVOKED" || state == "EXPIRED" || state == "BLOCKED" || state == "UNKNOWN" {
		tx.Delete("watch/" + p.key())
	}
	return op
}

type receipt struct {
	Hash, Actor string
	Op          model.Operation
}

type quota struct{ Second, Count int64 }

func (s *Service) submit(ctx context.Context, a Identity, kind, id, hash string, throttle bool, fn func(*store.Tx) (model.Operation, error)) (model.Operation, error) {
	key := "receipts/" + a.domain() + kind + "/" + id
	var op model.Operation
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var prior receipt
		if err := tx.Read(key, &prior); err == nil {
			if prior.Hash != hash || prior.Actor != a.Subject {
				return model.Fail(409, "idempotency-conflict")
			}
			op = prior.Op
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		if s.Limit > 0 && throttle {
			var q quota
			k := "quota/" + a.Tenant
			if err := tx.Read(k, &q); err != nil && !errors.Is(err, store.Missing) {
				return err
			}
			sec := s.Now().Unix()
			if q.Second != sec {
				q = quota{Second: sec}
			}
			if q.Count >= s.Limit {
				return model.Fail(429, "tenant-throttled")
			}
			q.Count++
			tx.Put(k, q)
		}
		var err error
		op, err = fn(tx)
		if err != nil {
			return err
		}
		tx.Put(key, receipt{hash, a.Subject, op})
		return nil
	})
	return op, err
}

func (s *Service) Evaluate(ctx context.Context, a Identity, e model.Evaluation) (model.Operation, error) {
	if !e.Valid() {
		return model.Operation{}, model.Fail(400, "invalid-evaluation")
	}
	if a.Scope != e.Scope || a.Role != "sre" && a.Role != "automation" || e.Mode == "Guarded" && a.Role != "sre" {
		return model.Operation{}, model.Fail(403, "forbidden")
	}
	return s.submit(ctx, a, "evaluate", e.RequestID, model.Hash(e), true, func(tx *store.Tx) (model.Operation, error) {
		if e.Mode == "Guarded" && (!s.Guarded || e.AtomicShards && (!s.StrictObservations || s.ValidateTargets == nil)) {
			return model.Operation{}, model.Fail(422, "guard-disabled")
		}
		var pending int
		k := "pending/" + a.Tenant
		if err := tx.Read(k, &pending); err != nil && !errors.Is(err, store.Missing) {
			return model.Operation{}, err
		}
		if pending >= 128 {
			return model.Operation{}, model.Fail(429, "queue-full")
		}
		tx.Put(k, pending+1)
		p := Plan{ID: model.NewID(), Domain: a.domain(), Operation: model.NewID(), Request: e, Requester: a.Subject, Created: s.Now().Unix()}
		if e.Replaces != "" {
			var parent Plan
			if err := tx.Read("plans/"+p.Domain+e.Replaces, &parent); err != nil {
				return model.Operation{}, err
			}
			if parent.Request.Mode != "Guarded" || parent.State != "HOLD" && parent.State != "REVOKED" || parent.Domain != p.Domain {
				return model.Operation{}, model.Fail(409, "prior-active")
			}
			prior := &planner.PreviousPlan{ID: parent.ID, Digest: model.Hash(parent.Decision), State: parent.State, Version: parent.Version, Held: map[string]int64{}, Ingresses: []string{}}
			if parent.Reserved {
				prior.Held = parent.Charges
				for _, c := range parent.Commands {
					prior.Ingresses = append(prior.Ingresses, c.Audience)
				}
			}
			p.Previous = prior
		}
		tx.Put("decisions/"+p.Domain+e.RequestID, p.ID)
		tx.Put("plan/"+p.key(), true)
		return s.save(tx, &p, "PENDING", a.Subject, "evaluate", model.Hash(e)), nil
	})
}

func (s *Service) Operation(ctx context.Context, a Identity, id string) (model.Operation, error) {
	return store.Get[model.Operation](ctx, s.DB, "ops/"+a.domain()+id)
}

func (s *Service) Decision(ctx context.Context, a Identity, id string) (Plan, error) {
	pid, err := store.Get[string](ctx, s.DB, "decisions/"+a.domain()+id)
	if err != nil {
		return Plan{}, err
	}
	p, err := store.Get[Plan](ctx, s.DB, "plans/"+a.domain()+pid)
	if err == nil && p.State == "PENDING" {
		return Plan{}, model.Fail(409, "not-ready")
	}
	return p, err
}

func (s *Service) Evidence(ctx context.Context, a Identity, digest string) (planner.Evidence, error) {
	return store.Get[planner.Evidence](ctx, s.DB, "proof/"+a.domain()+digest)
}

func (s *Service) History(ctx context.Context, a Identity, id string, after int64) ([]Audit, error) {
	if a.Role != "auditor" && a.Role != "sre" && a.Role != "operator" {
		return nil, model.Fail(403, "forbidden")
	}
	prefix := "audit/" + a.domain() + id + "/"
	keys, err := s.DB.Scan(ctx, prefix, fmt.Sprintf("%s%020d", prefix, after), 100)
	if err != nil {
		return nil, err
	}
	records, err := store.Many[Audit](ctx, s.DB, "", keys)
	if err != nil {
		return nil, err
	}
	out := make([]Audit, 0, len(keys))
	for _, k := range keys {
		v, ok := records[k]
		if !ok {
			return nil, model.Fail(503, "incomplete-audit")
		}
		out = append(out, v)
	}
	return out, nil
}
