package insights

import (
	"context"
	"slices"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/platform"
	"infershift/internal/simulation"
	"infershift/internal/store"
)

type ReviewRequest struct {
	RequestID, Action, ReportHash string
	Version                       int64
}

type Review struct {
	Candidate                            string `json:",omitempty"`
	RequestID, Action, ReportHash, Actor string
	At                                   int64
}

func reviewCalibration(ctx context.Context, s *control.Service, a control.Identity, id string, r ReviewRequest) (Review, error) {
	if a.Role != "sre" && a.Role != "operator" {
		return Review{}, model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(id) || !model.Digest.MatchString(r.ReportHash) || !slices.Contains([]string{"APPROVE", "REJECT"}, r.Action) || r.Version < 1 {
		return Review{}, model.Fail(400, "invalid-review")
	}
	domain := platform.Domain(a)
	key := domain + id
	return once(ctx, s, a, "calibration-review", r.RequestID, []any{id, r}, func(tx *store.Tx) (Review, error) {
		var j Job
		if err := tx.Read("experiments/"+key, &j); err != nil {
			return Review{}, err
		}
		if j.Requester == a.Subject {
			return Review{}, model.Fail(403, "independent-review-required")
		}
		if j.Version != r.Version {
			return Review{}, model.Fail(412, "stale-version")
		}
		if j.State != "SUCCEEDED" || j.Review != nil {
			return Review{}, model.Fail(409, "invalid-state")
		}
		var report simulation.Comparison
		if err := tx.Read("experiment-report/"+key, &report); err != nil {
			return Review{}, err
		}
		if j.ReportHash != r.ReportHash || model.Hash(report) != r.ReportHash {
			return Review{}, model.Fail(409, "report-mismatch")
		}
		var x simulation.Experiment
		if err := tx.Read("experiment-spec/"+key, &x); err != nil {
			return Review{}, err
		}
		if model.Hash(x) != j.InputHash {
			return Review{}, model.Fail(409, "input-mismatch")
		}
		if len(report.Fits) == 0 {
			return Review{}, model.Fail(422, "no-calibration")
		}
		now := s.Now().Unix()
		review := Review{RequestID: r.RequestID, Action: r.Action, ReportHash: r.ReportHash, Actor: a.Subject, At: now}
		if r.Action == "APPROVE" {
			var m control.Manifest
			if err := tx.Read("current/"+domain, &m); err != nil {
				return Review{}, err
			}
			if m != j.Manifest || report.State == "UNKNOWN" || report.Calibration != m.Calibration || report.Policy != m.Policy {
				return Review{}, model.Fail(409, "stale-calibration")
			}
			for _, f := range report.Fits {
				if f.Status != "VALIDATED" || f.ValidUntil <= now || f.SafeRPS <= 0 {
					return Review{}, model.Fail(422, "calibration-unverified")
				}
			}
			var base planner.Calibration
			if err := tx.Read("inputs/"+domain+m.Calibration, &base); err != nil {
				return Review{}, err
			}
			if model.Hash(base) != m.Calibration {
				return Review{}, model.Fail(409, "input-mismatch")
			}
			var snap planner.Snapshot
			if err := tx.Read("inputs/"+domain+m.Snapshot, &snap); err != nil {
				return Review{}, err
			}
			if model.Hash(snap) != m.Snapshot {
				return Review{}, model.Fail(409, "input-mismatch")
			}
			next := simulation.AdjustedCalibration(base, report.Fits)
			next.Binding = snap.CalibrationBinding()
			next.Revision++
			review.Candidate = model.Hash(next)
			tx.Put("calibration-stage/"+key+"/"+review.Candidate, next)
		}
		j.Version++
		j.Review = &review
		save(tx, key, j)
		return review, nil
	})
}
