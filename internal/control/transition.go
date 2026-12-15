package control

import (
	"context"
	"errors"
	"slices"

	registry "infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
)

func allowed(role, action string) bool {
	switch action {
	case "APPROVE":
		return role == "approver"
	case "RESERVE", "APPLY":
		return role == "executor"
	case "HOLD", "COMPENSATE", "REVOKE":
		return role == "sre" || role == "executor" || role == "operator"
	}
	return false
}

func (s *Service) fresh(tx *store.Tx, p Plan) error {
	if !s.Guarded {
		return model.Fail(422, "guard-disabled")
	}
	if s.StrictObservations && p.Policy.Observer == "" {
		return model.Fail(409, "observer-required")
	}
	if s.Now().Unix() >= p.Expires {
		return model.Fail(409, "expired-plan")
	}
	var m Manifest
	if err := tx.Read("current/"+p.Domain, &m); err != nil {
		return err
	}
	if !m.matches(p.Request) {
		return model.Fail(409, "stale-snapshot")
	}
	var snapshot planner.Snapshot
	if err := s.checkAtomic(tx, p, &snapshot); err != nil {
		return err
	}
	if !p.Policy.Reachable(p.Decision.Steps[0].Limits) {
		return model.Fail(409, "unreachable-samples")
	}
	if !p.Observed {
		if s.StrictObservations && !p.Policy.AllowStatic {
			return model.Fail(409, "topology-required")
		}
		if err := staticAllowed(tx, p.Domain); err != nil {
			return err
		}
	} else {
		// Atomic balance validation already loaded and hashed this exact
		// snapshot under the same transaction's revision fence.
		if !p.Request.AtomicShards {
			if err := tx.Read("inputs/"+p.Domain+p.Request.Snapshot, &snapshot); err != nil {
				return err
			}
		}
		if err := checkSources(tx, p.Domain, snapshot, s.Now().Unix(), p.Policy.MaxSkewMS); err != nil {
			return err
		}
	}
	if err := s.checkPaths(tx, p); err != nil {
		return err
	}
	return registry.Check(tx, p.Domain, p.Decision.Steps[0].Limits, s.Now().Unix())
}

func (s *Service) Transition(ctx context.Context, a Identity, id string, version int64, t model.Transition) (model.Operation, error) {
	if !t.Valid() || !model.ID.MatchString(id) {
		return model.Operation{}, model.Fail(400, "invalid-transition")
	}
	if !allowed(a.Role, t.Action) {
		return model.Operation{}, model.Fail(403, "forbidden")
	}
	if t.Step != 0 {
		return model.Operation{}, model.Fail(422, "first-step-only")
	}
	return s.submit(ctx, a, "transition", t.RequestID, model.Hash([]any{id, t}), slices.Contains([]string{"APPROVE", "RESERVE", "APPLY"}, t.Action), func(tx *store.Tx) (model.Operation, error) {
		var p Plan
		if err := tx.Read("plans/"+a.domain()+id, &p); err != nil {
			return model.Operation{}, err
		}
		if p.Version != version {
			return model.Operation{}, model.Fail(412, "stale-version")
		}
		if p.Request.Mode != "Guarded" || p.Decision.Verdict != "CANDIDATE" {
			return model.Operation{}, model.Fail(422, "not-executable")
		}
		if t.Digest != model.Hash(p.Decision) || t.Evidence != p.Decision.Proof {
			return model.Operation{}, model.Fail(409, "digest-conflict")
		}
		if slices.Contains([]string{"APPROVE", "RESERVE", "APPLY"}, t.Action) {
			if p.Expires-s.Now().Unix() < p.Policy.VerificationSec() {
				return model.Operation{}, model.Fail(409, "insufficient-window")
			}
			if err := s.fresh(tx, p); err != nil {
				return model.Operation{}, err
			}
		}
		p.Operation = model.NewID()
		state := ""
		switch t.Action {
		case "APPROVE":
			if a.Subject == p.Requester {
				return model.Operation{}, model.Fail(403, "self-approval")
			}
			if p.State == "PROPOSED" {
				p.Approver = a.Subject
				state = "APPROVED"
			}
		case "RESERVE":
			if p.State == "APPROVED" {
				if err := s.prepare(tx, &p, false); err != nil {
					return model.Operation{}, err
				}
				state = "RESERVED"
			}
		case "APPLY":
			if p.State == "RESERVED" {

				if err := s.activate(tx, &p); err != nil {
					return model.Operation{}, err
				}
				state = "APPLYING"
				tx.Put("deliver/"+p.key(), true)
			}
		case "HOLD", "REVOKE", "COMPENSATE":
			if !p.Reserved || t.Action == "COMPENSATE" && p.State != "HOLD" {
				break
			}
			if err := s.stop(tx, &p); err != nil {
				return model.Operation{}, err
			}
			state = "COMPENSATING"
			if t.Action == "HOLD" {
				state = "HOLD"
			}
			tx.Delete("deliver/" + p.key())
			tx.Put("stop/"+p.key(), true)
		}
		if state == "" {
			return model.Operation{}, model.Fail(409, "invalid-state")
		}
		return s.save(tx, &p, state, a.Subject, t.Action, t.Evidence), nil
	})
}

func (s *Service) protect(tx *store.Tx, p *Plan, reason string) error {
	if !p.Reserved {
		s.save(tx, p, "EXPIRED", "watch", reason, p.Decision.Proof)
		return nil
	}
	if err := s.stop(tx, p); err != nil {
		return err
	}
	tx.Delete("deliver/" + p.key())
	tx.Put("stop/"+p.key(), true)
	s.save(tx, p, "HOLD", "watch", reason, p.Decision.Proof)
	return nil
}

func (p Plan) TelemetryUntil() int64 {
	if p.Applied <= 0 {
		return 0
	}
	return max(p.Applied, p.LastWindow) + 2*planner.WindowSec + 1
}
func (s *Service) Watch(ctx context.Context, key string) error {
	_, err := s.watchedPlan(ctx, key)
	return err
}

// Return exactly the version validated by the watch transaction. Never
// renew a different version fetched after the check.
func (s *Service) watchedPlan(ctx context.Context, key string) (Plan, error) {
	var p Plan
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		p = Plan{}
		if err := tx.Read("plans/"+key, &p); err != nil {
			return err
		}
		if p.Reserved {
			var held Summary
			if err := tx.Read("reserved/"+p.key(), &held); errors.Is(err, store.Missing) {
				tx.Put("reserved/"+p.key(), p.summary())
			} else if err != nil {
				return err
			}
		}
		if p.State == "HOLD" || p.State == "COMPENSATING" || p.State == "REVOKED" || p.State == "EXPIRED" {
			return nil
		}
		if err := s.fresh(tx, p); err != nil {
			var f *model.Fault
			if !p.Reserved && errors.As(err, &f) && (f.Code == "route-unconfirmed" || f.Code == "target-unavailable") {
				return nil
			}
			if !errors.As(err, &f) && !errors.Is(err, store.Missing) {
				return err
			}
			return s.protect(tx, &p, "authorization-invalid")
		}
		if p.Applied > 0 && s.Now().Unix() >= p.TelemetryUntil() {
			return s.protect(tx, &p, "telemetry-missing")
		}
		return nil
	})
	return p, err
}

type Window struct {
	Streams      []StreamRange `json:"streams,omitempty"`
	Watermark    int64         `json:"watermark,omitempty"`
	SourceDigest string        `json:"sourceDigest,omitempty"`
	Groups       []Group       `json:"groups,omitempty"`
	RequestID    string        `json:"requestId"`
	Digest       string        `json:"planDigest"`
	End          int64         `json:"endUnix"`
	Samples      int64         `json:"samples"`
	Delivered    int64         `json:"delivered"`
	TTFT         int64         `json:"ttftP99ms"`
	TPOT         int64         `json:"tpotP99ms"`
	Mature       bool          `json:"mature"`
	Healthy      bool          `json:"resourcesHealthy"`
}

func (s *Service) Observe(ctx context.Context, a Identity, id string, w Window) (model.Operation, error) {
	if a.Role != "observer" {
		return model.Operation{}, model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(w.RequestID) || !model.Digest.MatchString(w.Digest) || w.Delivered > w.Samples {
		return model.Operation{}, model.Fail(400, "invalid-window")
	}
	return s.submit(ctx, a, "window", w.RequestID, model.Hash([]any{id, w}), false, func(tx *store.Tx) (model.Operation, error) {
		var p Plan
		if err := tx.Read("plans/"+a.domain()+id, &p); err != nil {
			return model.Operation{}, err
		}
		if p.Policy.Observer != "" && p.Policy.Observer != a.Subject {
			return model.Operation{}, model.Fail(403, "wrong-observer")
		}
		if (p.State != "VERIFYING" && p.State != "COMMITTED") || model.Hash(p.Decision) != w.Digest {
			return model.Operation{}, model.Fail(409, "invalid-state")
		}
		now := s.Now().Unix()
		if w.End <= p.LastWindow || w.End > now || now-w.End > planner.WindowSec || w.End < p.Applied {
			return model.Operation{}, model.Fail(409, "stale-window")
		}
		digest := model.Hash(w)
		tx.Put("windows/"+p.key()+"/"+digest, w)
		missingTPOT := w.TPOT == 0 && slices.ContainsFunc(p.Policy.Classes, func(c planner.Class) bool { return c.Output > 1 })
		invalidStream := false
		if s.StrictObservations || len(w.Streams) > 0 {
			if err := AdvanceStreams(tx, "window-progress/"+p.key(), w.Streams, w.SourceDigest); err != nil {
				var f *model.Fault
				if !errors.As(err, &f) {
					return model.Operation{}, err
				}
				invalidStream = true
			}
		}
		if invalidStream || !w.covers(p, now) || missingTPOT ||
			!w.Mature ||
			!w.Healthy ||
			w.Samples < p.Policy.MinSamples ||
			w.Delivered != w.Samples ||
			w.TTFT == 0 ||
			w.TTFT > p.Policy.TTFTms ||
			w.TPOT > p.Policy.TPOTms ||
			now >= p.Expires {
			if err := s.protect(tx, &p, "failed-window"); err != nil {
				return model.Operation{}, err
			}
			var op model.Operation
			err := tx.Read("ops/"+p.Domain+p.Operation, &op)
			return op, err
		}
		if w.End < max(p.Applied, p.LastWindow)+planner.WindowSec {
			return model.Operation{}, model.Fail(409, "overlapping-window")
		}
		// A healthy sample cannot renew an expired lease or prove a full group.
		if s.StrictObservations && len(p.Policy.Regional) > 0 {
			live, err := s.liveDistribution(tx, p)
			if err == nil && len(live.Unavailable) != 0 {
				err = model.Fail(409, "route-unconfirmed")
			}
			if err != nil {
				var f *model.Fault
				if !errors.Is(err, store.Missing) && (!errors.As(err, &f) || f.Retryable) {
					return model.Operation{}, err
				}
				if err := s.protect(tx, &p, "authorization-invalid"); err != nil {
					return model.Operation{}, err
				}
				var op model.Operation
				err := tx.Read("ops/"+p.Domain+p.Operation, &op)
				return op, err
			}
		} else if err := s.fresh(tx, p); err != nil {
			return model.Operation{}, err
		}
		if w.End != p.LastWindow+planner.WindowSec {
			p.Windows = 0
		}
		p.LastWindow = w.End
		p.Windows++
		state := p.State
		if p.Windows >= planner.RequiredWindows && w.End-p.Applied >= p.Policy.HoldSec {
			state = "COMMITTED"
		}
		return s.save(tx, &p, state, a.Subject, "observe", digest), nil
	})
}
