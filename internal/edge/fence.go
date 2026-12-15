package edge

import (
	"context"
	"errors"
	"time"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/store"
)

// Only routing metadata is shared. The final execution limits remain in the
// regional gateway. A refusal must survive both replica changes and restarts.
type steeringFence struct {
	At, Until            int64
	Plan, Group, Binding string
	Closed               bool
	ClosedAt             int64  `json:",omitempty"`
	Outage               string `json:",omitempty"`
}

func (e *Edge) fenceKey() string {
	return "steering/" + e.cfg.Domain + e.cfg.Anchor + "/" + e.cfg.Class
}
func projectionFence(v *steering) steeringFence {
	return steeringFence{At: v.At, Until: v.Until, Plan: v.Plan, Group: v.Group, Binding: model.Hash([]any{v.PlanID, v.Limits}), Outage: v.outage}
}
func (e *Edge) advance(ctx context.Context, v *steering) error {
	candidate := projectionFence(v)
	return store.Update(ctx, e.db, func(tx *store.Tx) error {
		next := candidate
		var old steeringFence
		if err := tx.Read(e.fenceKey(), &old); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		next.ClosedAt = old.ClosedAt
		if old == next {
			return nil
		}
		if next.At < old.At || next.At == old.At && (old.Closed || next.Plan != old.Plan || next.Group != old.Group || next.Until < old.Until || old.Outage != "" && next.Outage != old.Outage) ||
			old.Plan != "" && (next.Plan == old.Plan || next.Group == old.Group) && (next.Plan != old.Plan || next.Group != old.Group || next.Binding != old.Binding) {
			return model.Fail(412, "stale-projection")
		}
		if next.Outage != old.Outage {
			next.ClosedAt = max(next.ClosedAt, next.At-1)
		}
		tx.Put(e.fenceKey(), next)
		return nil
	})
}
func (e *Edge) withdraw(ctx context.Context) error {
	e.live.Store(nil)
	return store.Update(ctx, e.db, func(tx *store.Tx) error {
		var old steeringFence
		if err := tx.Read(e.fenceKey(), &old); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		now := e.now().Unix()
		if old.Closed && old.At >= now {
			return nil
		}
		old.At = max(now, old.At)
		old.Closed = true
		old.ClosedAt = old.At
		tx.Put(e.fenceKey(), old)
		return nil
	})
}
func (f steeringFence) allows(v *steering, now int64) bool {
	return v != nil && !f.Closed && v.At > f.ClosedAt && f.Plan == v.Plan && f.Group == v.Group && f.Outage == v.outage && now >= max(f.At, v.At) && now < min(f.Until, v.Until)
}

func (e *Edge) confirmed(ctx context.Context) *control.Distribution {
	v := e.active()
	if v == nil {
		return nil
	}
	step, done := context.WithTimeout(ctx, time.Second)
	defer done()
	f, err := store.Get[steeringFence](step, e.db, e.fenceKey())
	if err != nil || !f.allows(v, e.now().Unix()) {
		return nil
	}
	return &v.Distribution
}
