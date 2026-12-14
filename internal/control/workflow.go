package control

import (
	"context"
	"fmt"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/store"
)

func (s *Service) TransitionResult(ctx context.Context, a Identity, id string) (model.Operation, error) {
	if !model.ID.MatchString(id) {
		return model.Operation{}, model.Fail(400, "invalid-id")
	}
	row, err := store.Get[receipt](ctx, s.DB, "receipts/"+a.domain()+"transition/"+id)
	if err != nil {
		return model.Operation{}, err
	}
	if row.Actor != a.Subject {
		return model.Operation{}, model.Fail(403, "forbidden")
	}
	return row.Op, nil
}

func (s *Service) ProtectiveReadback(ctx context.Context, a Identity, plan, operation, action string, version int64) (string, error) {
	digest, _, err := s.ProtectiveObservation(ctx, a, plan, operation, action, version)
	return digest, err
}

func (s *Service) ProtectiveObservation(ctx context.Context, a Identity, plan, operation, action string, version int64) (string, int64, error) {
	if !model.ID.MatchString(plan) || !model.ID.MatchString(operation) {
		return "", 0, model.Fail(400, "invalid-id")
	}
	key := a.domain() + plan
	p, err := store.Get[Plan](ctx, s.DB, "plans/"+key)
	if err != nil {
		return "", 0, err
	}
	if p.Operation != operation || p.Version < version {
		return "", 0, model.Fail(409, "operation-superseded")
	}
	if p.Version == version {
		return "", 0, nil
	}
	if action == "HOLD" {
		if p.State != "HOLD" || !p.Reserved {
			return "", 0, model.Fail(409, "hold-unconfirmed")
		}
	} else if p.State != "REVOKED" || p.Reserved {
		return "", 0, model.Fail(409, "release-unconfirmed")
	}
	audit, err := store.Get[Audit](ctx, s.DB, fmt.Sprintf("audit/%s/%020d", key, p.Version))
	if err != nil {
		return "", 0, err
	}
	if audit.Operation != operation || audit.Action != "readback" || audit.Actor != "dispatcher" || audit.State != p.State {
		return "", 0, model.Fail(409, "readback-mismatch")
	}
	receipts, err := store.Get[[]authority.Receipt](ctx, s.DB, "readback/"+key+"/"+audit.Evidence)
	if err != nil {
		return "", 0, err
	}
	if len(receipts) == 0 || len(receipts) != len(p.Commands) || model.Hash(receipts) != audit.Evidence {
		return "", 0, model.Fail(409, "readback-incomplete")
	}
	for i, r := range receipts {
		cmd := p.Commands[i]
		if len(cmd.Limits) != 1 || r.Limit != cmd.Limits[0] || r.Limit.RPS != 0 || r.Frozen || action != "HOLD" && (!r.Drained || r.Active != 0) {
			return "", 0, model.Fail(409, "readback-mismatch")
		}
	}
	return audit.Evidence, audit.Time, nil
}
