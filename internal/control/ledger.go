package control

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"infershift/internal/authority"
	"infershift/internal/limits"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
)

func (s *Service) budgets(ctx context.Context, b planner.Bundle) (map[string]planner.Budget, error) {
	return store.Many[planner.Budget](ctx, s.DB, "ledger/", ledgerKeys(b))
}

// FrozenBudgets makes unclaimed global balances explicit after a successful
// revision-pinned read. An owner split needs separate, verified evidence.
func (s *Service) FrozenBudgets(ctx context.Context, b planner.Bundle) (map[string]planner.Budget, error) {
	keys := ledgerKeys(b)
	rows, err := store.Many[planner.Budget](ctx, s.DB, "ledger/", keys)
	if err != nil {
		return nil, err
	}
	for _, key := range keys {
		if _, exists := rows[key]; !exists {
			rows[key] = planner.Budget{}
		}
	}
	return rows, nil
}

func ledgerKeys(b planner.Bundle) []string {
	keys := slices.Collect(maps.Keys(b.Snapshot.Resources))
	for _, p := range b.Snapshot.Pools {
		keys = append(keys, "pool-rate/"+p.ID)
	}
	keys = append(keys, "policy/"+b.Tenant+"/"+b.Scope)
	return keys
}

type fence struct {
	Owner      string
	Epoch, Seq int64
}

func updateLedger(tx *store.Tx, p *Plan, reserve bool) error {
	if p.Reserved == reserve {
		return model.Fail(409, "reservation-conflict")
	}
	if err := p.own(tx, reserve); err != nil {
		return err
	}
	if reserve || p.QuotaTracked {
		delta := limits.Quota{}
		for _, l := range p.Decision.Steps[0].Limits {
			delta.RPS += l.RPS + l.Retry
			delta.InFlight += l.InFlight
		}
		if !reserve {
			delta.RPS = -delta.RPS
			delta.InFlight = -delta.InFlight
		}
		if err := limits.Apply(tx, p.Domain, delta); err != nil {
			return err
		}
		p.QuotaTracked = reserve
	}
	for _, k := range slices.Sorted(maps.Keys(p.Charges)) {
		amount := p.Charges[k]
		var v planner.Budget
		if err := tx.Read("ledger/"+k, &v); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		if reserve {
			cap := p.Ceilings[k]
			if v.Partition != "" {
				cap = min(cap, v.Share)
			}
			if v.Used > 0 {
				cap = min(cap, v.Ceiling)
			}
			if amount <= 0 || amount > cap-v.Used {
				return model.Fail(409, "budget-conflict")
			}
			v.Ceiling = cap
			v.Used += amount
		} else {
			if amount > v.Used {
				return model.Fail(409, "ledger-conflict")
			}
			v.Used -= amount
		}
		tx.Put("ledger/"+k, v)
	}
	p.Reserved = reserve
	return nil
}

func (p Plan) prefetchFences(tx *store.Tx) error {
	if !p.Request.AtomicShards || len(p.Decision.Steps) == 0 {
		return nil
	}
	keys := []string{}
	for _, l := range p.Decision.Steps[0].Limits {
		keys = append(keys, "fences/"+l.Route())
	}
	return tx.Prefetch(keys)
}
func (s *Service) prepare(tx *store.Tx, p *Plan, stop bool) error {
	limits := p.Decision.Steps[0].Limits
	group := p.Policy.Cells
	if p.Request.AtomicShards {
		group = p.Policy.AtomicCells
	}
	if _, ok := group(limits, len(p.Charges), p.SourceCount); !stop && !ok {
		return model.Fail(422, "cell-too-large")
	}
	if !stop {
		if err := updateLedger(tx, p, true); err != nil {
			return err
		}
	}
	if err := p.prefetchFences(tx); err != nil {
		return err
	}
	p.Commands = nil
	now := s.Now()
	end := time.Unix(p.Expires, 0)
	if stop {
		end = now.Add(10 * time.Minute)
	}
	digest := model.Hash(p.Decision)
	resourceSet := model.Hash(p.Charges)
	for _, l := range limits {
		k := "fences/" + l.Route()
		var f fence
		if err := tx.Read(k, &f); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		if stop {
			if f.Owner != p.key() {
				return model.Fail(409, "owner-conflict")
			}
			l.RPS, l.Retry, l.InFlight, l.Burst = 0, 0, 0, 0
		} else {
			if f.Owner != "" {
				return model.Fail(409, "route-busy")
			}
			f.Owner = p.key()
			f.Epoch++
		}
		f.Seq++
		tx.Put(k, f)
		payload := authority.Payload{
			RequireProof: len(p.Policy.Regional) > 0,
			ID:           model.NewID(),
			Scope:        p.Request.Scope,
			Issuer:       s.Issuer,
			Audience:     l.Ingress,
			Trust:        s.Trust,
			Epoch:        f.Epoch,
			Seq:          f.Seq,
			Plan:         digest,
			Resources:    resourceSet,
			Config:       p.Config[l.Route()],
			From:         now.Add(-2 * time.Second).UTC().Format(time.RFC3339),
			Until:        end.UTC().Format(time.RFC3339),
			Limits:       []model.Limit{l},
			KeyID:        s.KeyID,
		}
		payload.Commit = model.Hash([]any{p.key(), p.Approver, p.Version + 1, payload})
		p.Commands = append(p.Commands, payload)
	}
	p.writeIntents(tx)
	return nil
}

func release(tx *store.Tx, p *Plan) error {
	if p.Request.AtomicShards {
		if err := checkAtomicBalances(tx, *p, new(planner.Snapshot)); err != nil {
			return err
		}
	}
	if err := updateLedger(tx, p, false); err != nil {
		return err
	}
	if err := p.prefetchFences(tx); err != nil {
		return err
	}
	for _, cmd := range p.Commands {
		k := "fences/" + cmd.Limits[0].Route()
		var f fence
		if err := tx.Read(k, &f); err != nil {
			return err
		}
		if f.Owner != p.key() || f.Seq != cmd.Seq || cmd.Limits[0].RPS != 0 {
			return model.Fail(409, "owner-conflict")
		}
		f.Owner = ""
		tx.Put(k, f)
	}
	return nil
}
