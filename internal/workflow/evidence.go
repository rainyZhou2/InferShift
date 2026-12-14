package workflow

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

type StepEvidence struct {
	Index                                        int
	Kind, RequestID, Target, Pool, Plan          string
	Started, Finished, TargetVersion, Generation int64
	SampleStatus, SampleDigest                   string
	SampleAt                                     int64
	Proof, Snapshot, DecisionDigest              string
	Digest, ApprovalID, Approver                 string
	ApprovedAt                                   int64
	ReceiptID, ReceiptState                      string
	ReceiptVersion, SubmittedAt                  int64
	Readback, Result                             string
	ObservedAt, ReadbackAt                       int64
}

func (e *Execution) stepRecord() *StepEvidence {
	for i := range e.Evidence {
		if e.Evidence[i].Index == e.Index {
			return &e.Evidence[i]
		}
	}
	r := StepEvidence{Index: e.Index, Kind: e.Recipe.Steps[e.Index].Kind, Target: e.Recipe.Target, RequestID: model.Hash([]any{e.ID, e.Index})[7:39]}
	if r.planAction() {
		r.Plan = e.Recipe.Plan
	}
	e.Evidence = append(e.Evidence, r)
	return &e.Evidence[len(e.Evidence)-1]
}

func (r StepEvidence) planAction() bool {
	return slices.Contains([]string{"HOLD", "REVOKE", "COMPENSATE"}, r.Kind)
}

func (r *StepEvidence) observe(c fleet.Cluster, now int64) {
	r.Pool, r.TargetVersion, r.Generation = c.Pool, c.Version, c.Generation
	r.SampleAt = c.Latest().At
	switch {
	case r.SampleAt == 0:
		r.SampleStatus = "MISSING"
	case !c.Fresh(now):
		r.SampleStatus = "STALE"
	default:
		r.SampleStatus = "FRESH"
	}
	if r.SampleAt != 0 {
		r.SampleDigest = model.Hash(c.Latest())
	}
}

func (e *Execution) submitted(ctx context.Context, s *control.Service, now int64) error {
	e.committed = true
	r := e.stepRecord()
	if r.planAction() {
		if e.Protection != nil {
			alarm, err := store.Get[string](ctx, s.DB, "flow-alarm/"+platform.Domain(e.Owner)+r.RequestID)
			if err != nil {
				return err
			}
			e.Protection.AlarmID = alarm
		}
		op, err := s.TransitionResult(ctx, e.Owner, r.RequestID)
		if err != nil {
			return err
		}
		r.ReceiptID, r.ReceiptVersion, r.ReceiptState = op.ID, op.Version, op.State
	} else {
		v, err := s.Fleet().CommandResult(ctx, e.Owner.FleetActor(), r.RequestID)
		if err != nil {
			return err
		}
		if v.ID != e.Recipe.Target {
			return model.Fail(409, "receipt-target-mismatch")
		}
		r.ReceiptID, r.ReceiptVersion, r.ReceiptState = v.ID, v.Version, v.State
	}
	if r.ReceiptVersion != e.TargetVersion+1 {
		return model.Fail(409, "receipt-version-mismatch")
	}
	at, err := store.Get[int64](ctx, s.DB, "flow-submitted/"+platform.Domain(e.Owner)+r.RequestID)
	if err != nil && !errors.Is(err, store.Missing) {
		return err
	}
	r.SubmittedAt = at
	if at <= 0 || at >= e.ApprovedUntil || at >= e.Deadline {
		return model.Fail(409, "unconfirmed-submission-time")
	}
	r.Result = "SUBMITTED"
	e.State = "READBACK"
	e.Due = min(now+2, e.Deadline)
	e.record(now, "worker", r.Kind, r.Result)
	return nil
}

func (e *Execution) collect(ctx context.Context, s *control.Service, now int64) error {
	r := e.stepRecord()
	var digest string
	var err error
	if r.planAction() {
		digest, r.ObservedAt, err = s.ProtectiveObservation(ctx, e.Owner, r.Plan, r.ReceiptID, r.Kind, r.ReceiptVersion)
	} else {
		var c fleet.Cluster
		c, err = store.Get[fleet.Cluster](ctx, s.DB, "fleet/"+platform.Domain(e.Owner)+r.Target)
		if err == nil {
			if c.Generation != r.ReceiptVersion || c.State != r.ReceiptState {
				return model.Fail(409, "operation-superseded")
			}
			if c.DrainConfirmed(now) && r.Kind != "ACTIVATE" || r.Kind == "ACTIVATE" && c.Ready(now) && c.Latest().At > c.Changed {
				r.ObservedAt = c.Latest().At
				digest = model.Hash(c.Latest())
				e.observed = &c
			}
		}
	}
	if err != nil {
		return err
	}
	if digest != "" {
		r.Readback = digest
		r.ReadbackAt = s.Now().Unix()
	}
	return nil
}

func (e *Execution) verify(ctx context.Context, s *control.Service, now int64) error {
	if err := e.collect(ctx, s, now); err != nil {
		return err
	}
	r := e.stepRecord()
	now = s.Now().Unix()
	if r.Readback != "" {
		if now >= e.Deadline {
			if r.ObservedAt == 0 || r.ObservedAt < r.SubmittedAt || r.ObservedAt >= e.Deadline {
				return model.Fail(409, "readback-late")
			}
			e.record(now, "worker", r.Kind, "DELAYED_RECEIPT")
		}
		return e.finish(now, e.Recipe.Steps[e.Index], "VERIFIED")
	}
	if now >= e.Deadline {
		return model.Fail(409, "readback-unconfirmed")
	}
	e.Due = min(now+10, e.Deadline)
	return nil
}

func (e *Execution) retainLate(ctx context.Context, s *control.Service, k string, now int64) error {
	r := e.stepRecord()
	if r.Result != "readback-unconfirmed" || r.Readback != "" || e.Due > now {
		return nil
	}
	err := e.collect(ctx, s, now)
	var fault *model.Fault
	if err != nil && !errors.Is(err, store.Missing) && (!errors.As(err, &fault) || fault.Retryable) {
		return err
	}
	return store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var current Execution
		if err := tx.Read("runs/"+k, &current); err != nil || current.Version != e.Version {
			return err
		}
		if r.Readback == "" {
			if err != nil || now >= e.Deadline+fleet.Freshness {
				tx.Delete("flow/" + k)
			} else {
				tx.Put("flow/"+k, now+10)
			}
			return nil
		}
		action := "readback-late"
		if r.ObservedAt >= r.SubmittedAt && r.ObservedAt < e.Deadline {
			action = "DELAYED_RECEIPT"
		}
		current.Evidence = e.Evidence
		current.observed = e.observed
		current.record(r.ReadbackAt, "worker", r.Kind, action)
		return current.save(tx)
	})
}
