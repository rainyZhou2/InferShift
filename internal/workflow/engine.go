package workflow

import (
	"context"
	"errors"
	"fmt"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/governance"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"slices"
	"sync"
	"time"
)

func Run(ctx context.Context, s *control.Service) {
	var group sync.WaitGroup
	group.Go(func() { s.Run(ctx, "flow", 4, func(ctx context.Context, k string) error { return advance(ctx, s, k) }) })
	group.Go(func() {
		s.Run(ctx, "schedule", 2, func(ctx context.Context, k string) error { return schedule(ctx, s, k) })
	})
	group.Wait()
}
func matches(c fleet.Cluster, when string, now int64) bool {
	switch when {
	case "HEALTHY":
		return c.Ready(now)
	case "UNHEALTHY":
		return !c.Ready(now)
	case "CRITICAL":
		return slices.ContainsFunc(c.Alarms, func(v fleet.Alarm) bool { return v.Level == "critical" && v.Resolved == 0 })
	default:
		return true
	}
}
func (e Execution) active() bool {
	return e.State == "RUNNING" || e.State == "APPROVAL" || e.State == "AUTHORIZED" || e.State == "READBACK"
}
func advance(ctx context.Context, s *control.Service, k string) error {
	e, err := store.Get[Execution](ctx, s.DB, "runs/"+k)
	if err != nil {
		return err
	}
	now := s.Now().Unix()
	if e.State == "FAILED" && e.Index < len(e.Recipe.Steps) {
		return e.retainLate(ctx, s, k, now)
	}
	if !e.active() || e.Due > now {
		return nil
	}
	version := e.Version
	err = process(ctx, s, &e)
	now = s.Now().Unix()
	if err != nil {
		var f *model.Fault
		switch {
		case errors.As(err, &f) && !f.Retryable:
			e.record(now, "worker", "STOP", f.Code)
		case errors.Is(err, store.Missing):
			e.record(now, "worker", "STOP", "missing-input")
		default:
			return err
		}
		e.State = "FAILED"
		if e.Index < len(e.Recipe.Steps) {
			r := e.stepRecord()
			r.Result = e.History[len(e.History)-1].Result
			r.Finished = now
		}
	}
	return store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var current Execution
		if err := tx.Read("runs/"+k, &current); err != nil || current.Version != version {
			return err
		}
		if current.State == "AUTHORIZED" && !e.committed {
			var committed bool
			if err := tx.Read("flow-effect/"+platform.Domain(e.Owner)+current.stepRecord().RequestID, &committed); err != nil && !errors.Is(err, store.Missing) {
				return err
			}
			if committed {
				return store.Conflict
			}
		}
		if err := e.save(tx); err != nil {
			return err
		}
		if e.State == "FAILED" && e.Index < len(e.Recipe.Steps) && e.stepRecord().Result == "readback-unconfirmed" && now < e.Deadline+fleet.Freshness {
			tx.Put("flow/"+k, now+10)
		}
		return nil
	})
}
func process(ctx context.Context, s *control.Service, e *Execution) error {
	a := e.Owner
	d := platform.Domain(a)
	now := s.Now().Unix()
	if e.State == "APPROVAL" {
		return model.Fail(409, "approval-expired")
	}
	if e.Index == len(e.Recipe.Steps) {
		if e.Due >= e.Deadline {
			return model.Fail(409, "workflow-expired")
		}
		e.State = "DONE"
		e.record(now, "worker", "WAIT", "DONE")
		return nil
	}
	step := e.Recipe.Steps[e.Index]
	record := e.stepRecord()
	if e.State == "READBACK" {
		return e.verify(ctx, s, now)
	}
	if record.Started == 0 {
		record.Started = now
	}
	rid := record.RequestID
	marker := "flow-effect/" + d + rid
	if e.State == "AUTHORIZED" {
		if _, err := store.Get[bool](ctx, s.DB, marker); err == nil {
			return e.submitted(ctx, s, now)
		} else if !errors.Is(err, store.Missing) {
			return err
		}
	}
	if now >= e.Deadline {
		return model.Fail(409, "workflow-expired")
	}
	if err := governance.Allowed(ctx, s.DB, a); err != nil {
		return err
	}
	c, err := store.Get[fleet.Cluster](ctx, s.DB, "fleet/"+d+e.Recipe.Target)
	if err != nil {
		return err
	}
	if e.State == "RUNNING" {
		record.observe(c, now)
		if record.SampleAt > 0 {
			e.observed = &c
		}
	}
	if e.Protection == nil && !matches(c, step.When, now) {
		if e.State == "AUTHORIZED" {
			return model.Fail(409, "condition-changed")
		}
		return e.finish(now, step, "SKIPPED")
	}
	switch step.Kind {
	case "CHECK", "REPORT":
		if record.SampleStatus != "FRESH" {
			return e.finish(now, step, "SAMPLE_"+record.SampleStatus)
		}
		m := c.Latest()
		return e.finish(now, step, fmt.Sprintf("%s · ready=%t · RPS %d · KV %d%% · TTFT %d ms · TPOT %d ms", c.State, c.Ready(now), m.RPS, m.KV, m.TTFT, m.TPOT))
	case "WAIT":
		if now+step.DelaySec >= e.Deadline {
			return model.Fail(409, "workflow-expired")
		}
		return e.finish(now+step.DelaySec, step, "WAIT")
	case "EVALUATE":
		v, err := s.Preview(ctx, a, rid, c.Pool)
		if err != nil {
			return err
		}
		e.evaluation = &v
		e.Preview = &v.Decision
		record.Proof = v.Decision.Proof
		record.Snapshot = v.Decision.Snapshot
		record.DecisionDigest = model.Hash(v.Decision)
		return e.finish(now, step, v.Decision.Verdict)
	}
	var p control.Plan
	plan := record.planAction()
	version := c.Version
	if plan {
		p, err = store.Get[control.Plan](ctx, s.DB, "plans/"+d+e.Recipe.Plan)
		if err != nil {
			return err
		}
		if !boundPlan(p, c.Pool) {
			return model.Fail(409, "plan-unrelated")
		}
		version = p.Version
	}
	digest := model.Hash([]any{e.ID, e.Recipe, e.Index, version, c.Generation, p.Decision.Proof})
	var alarm string
	if arm := e.Protection; arm != nil {
		if !s.Guarded || !s.StrictObservations {
			return model.Fail(409, "guard-disabled")
		}
		if e.State != "AUTHORIZED" || step.Kind != "HOLD" || e.TargetVersion != version || p.State != "COMMITTED" || model.Hash(p.Decision) != arm.Decision || c.Generation != arm.Generation || c.RuleVersion != arm.RuleVersion || c.State != "ACTIVE" || c.Pool != record.Pool || now >= arm.Until || now >= e.ApprovedUntil || e.holdDigest() != e.Digest {
			return model.Fail(409, "approval-expired")
		}
		digest = e.Digest
		alarm = e.holdSignal(c, now)
		if alarm == "" {
			e.Due = min(now+5, e.ApprovedUntil)
			return nil
		}
	}
	if e.State == "RUNNING" {
		e.State = "APPROVAL"
		e.Due = min(now+900, e.Deadline)
		e.TargetVersion = version
		record.TargetVersion, record.Digest, record.Proof = version, digest, p.Decision.Proof
		record.Result = "APPROVAL"
		e.Digest = digest
		e.record(now, "worker", step.Kind, "APPROVAL")
		return nil
	}
	if digest != e.Digest || now >= e.ApprovedUntil {
		return model.Fail(409, "approval-expired")
	}
	deadline := time.Unix(min(e.ApprovedUntil, e.Deadline), 0)
	window, cancel, err := store.WithPermit(ctx, s.DB, deadline, s.Now)
	if errors.Is(err, store.PermitExpired) {
		return model.Fail(409, "approval-expired")
	}
	if err != nil {
		return err
	}
	defer cancel()
	guarded := store.Guarded(window, func(tx *store.Tx) error {
		var latest Execution
		if err := tx.Read("runs/"+d+e.ID, &latest); err != nil {
			return err
		}
		if latest.Version != e.Version || latest.State != "AUTHORIZED" || latest.Digest != digest || latest.ApprovedUntil != e.ApprovedUntil || !s.Now().Before(deadline) {
			return model.Fail(409, "approval-expired")
		}
		for _, actor := range []control.Identity{a, e.Reviewer} {
			if err := governance.Check(tx, actor); err != nil {
				return err
			}
		}
		var target fleet.Cluster
		if err := tx.Read("fleet/"+d+c.ID, &target); err != nil {
			return err
		}
		if c.Generation != target.Generation || !matches(target, step.When, s.Now().Unix()) {
			return model.Fail(409, "condition-changed")
		}
		if e.Protection != nil {
			if err := e.claimAlarm(tx, target, alarm, s.Now().Unix()); err != nil {
				return err
			}
		}
		var submitted bool
		if err := tx.Read(marker, &submitted); err == nil {
			return store.Conflict
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		tx.BeforeCommit(func(tx *store.Tx) error {
			var receipt struct{}
			key := "fleet-receipts/" + d + rid
			if plan {
				key = "receipts/" + d + "transition/" + rid
			}
			err := tx.Read(key, &receipt)
			at := s.Now()
			if !at.Before(deadline) {
				return model.Fail(409, "approval-expired")
			}
			if errors.Is(err, store.Missing) && !plan && step.Kind == "DRAIN" {
				return nil
			}
			if err != nil {
				return err
			}
			tx.Put(marker, true)
			tx.Put("flow-submitted/"+d+rid, at.Unix())
			return nil
		})
		return nil
	})
	if plan {
		_, err = s.Transition(guarded, a, p.ID, version, model.Transition{RequestID: rid, Digest: model.Hash(p.Decision), Evidence: p.Decision.Proof, Action: step.Kind})
	} else {
		_, err = s.Fleet().Command(guarded, a.FleetActor(), fleet.Command{RequestID: rid, Config: fleet.Config{ID: c.ID}, Version: version, Action: step.Kind})
	}
	if err != nil {
		if committed, lookup := store.Get[bool](ctx, s.DB, marker); lookup == nil && committed {
			return e.submitted(ctx, s, s.Now().Unix())
		} else if lookup != nil && !errors.Is(lookup, store.Missing) {
			return lookup
		}
		if errors.Is(err, store.PermitExpired) || !s.Now().Before(deadline) {
			return model.Fail(409, "approval-expired")
		}
		return err
	}
	return e.submitted(ctx, s, s.Now().Unix())
}
func (e *Execution) finish(now int64, step Step, result string) error {
	r := e.stepRecord()
	r.Result = result
	r.Finished = now
	e.State = "RUNNING"
	e.Index++
	e.Due = now
	e.Digest = ""
	e.Reviewer = control.Identity{}
	at := now
	if result == "WAIT" {
		at -= step.DelaySec
	}
	e.record(at, "worker", step.Kind, result)
	if e.Index == len(e.Recipe.Steps) && result != "WAIT" {
		e.State = "DONE"
	}
	return nil
}
