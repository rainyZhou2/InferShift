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

type ReleaseRequest struct {
	RequestID, Action, ReportHash, Candidate string
	Version                                  int64
}

type Release struct {
	RequestID, Action, Actor string
	At                       int64
	Manifest                 control.Manifest
}

func staged(tx *store.Tx, key string, j Job, b planner.Bundle, now int64) (planner.Calibration, error) {
	var next planner.Calibration
	var report simulation.Comparison
	if err := tx.Read("experiment-report/"+key, &report); err != nil {
		return next, err
	}
	if model.Hash(report) != j.Review.ReportHash || len(report.Fits) == 0 {
		return next, model.Fail(409, "report-mismatch")
	}
	for _, f := range report.Fits {
		if f.Status != "VALIDATED" || f.Holdout < 3 || 5*f.Holdout < f.Holdout+f.Training || f.ValidUntil <= now || f.HoldoutTo < b.Snapshot.AsOf-b.Policy.AgeSec || f.SafeRPS <= 0 || !model.Digest.MatchString(f.HardwareHash) || !model.Digest.MatchString(f.DeploymentHash) {
			return next, model.Fail(422, "calibration-unverified")
		}
	}
	if err := tx.Read("calibration-stage/"+key+"/"+j.Review.Candidate, &next); err != nil {
		return next, err
	}
	if next.Binding != b.Snapshot.CalibrationBinding() || model.Hash(next) != j.Review.Candidate || next.Revision != b.Calibration.Revision+1 {
		return next, model.Fail(409, "candidate-mismatch")
	}
	return next, nil
}

func releaseCalibration(ctx context.Context, s *control.Service, a control.Identity, id string, r ReleaseRequest) (Release, error) {
	if a.Role != "operator" {
		return Release{}, model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(id) || !model.Digest.MatchString(r.Candidate) || !model.Digest.MatchString(r.ReportHash) || !slices.Contains([]string{"PUBLISH", "INVALIDATE", "WITHDRAW"}, r.Action) || r.Version < 1 {
		return Release{}, model.Fail(400, "invalid-release")
	}
	domain := platform.Domain(a)
	key := domain + id
	return once(ctx, s, a, "calibration-release", r.RequestID, []any{id, r}, func(tx *store.Tx) (Release, error) {
		var j Job
		if err := tx.Read("experiments/"+key, &j); err != nil {
			return Release{}, err
		}
		if j.Version != r.Version {
			return Release{}, model.Fail(412, "stale-version")
		}
		if j.State != "SUCCEEDED" || j.Review == nil || j.Review.Action != "APPROVE" || j.Review.Actor == j.Requester || j.Review.Candidate != r.Candidate || j.ReportHash != r.ReportHash || j.Review.ReportHash != j.ReportHash {
			return Release{}, model.Fail(409, "candidate-mismatch")
		}
		expected, last := j.Manifest, ""
		if n := len(j.Releases); n > 0 {
			expected, last = j.Releases[n-1].Manifest, j.Releases[n-1].Action
		}
		if last == "WITHDRAW" || (r.Action == "PUBLISH") != (last == "") || last == "INVALIDATE" && r.Action != "WITHDRAW" {
			return Release{}, model.Fail(409, "invalid-state")
		}
		var m control.Manifest
		if err := tx.Read("current/"+domain, &m); err != nil {
			return Release{}, err
		}
		if m != expected && !(r.Action == "INVALIDATE" && m.Calibration == r.Candidate) {
			return Release{}, model.Fail(409, "stale-calibration")
		}
		b := planner.Bundle{Tenant: a.Tenant, Scope: a.Scope}
		for hash, dst := range map[string]any{m.Snapshot: &b.Snapshot, m.Policy: &b.Policy, m.Calibration: &b.Calibration} {
			if err := tx.Read("inputs/"+domain+hash, dst); err != nil {
				return Release{}, err
			}
			if model.Hash(dst) != hash {
				return Release{}, model.Fail(409, "input-mismatch")
			}
		}
		now := s.Now().Unix()
		switch r.Action {
		case "PUBLISH":
			next, err := staged(tx, key, j, b, now)
			if err != nil {
				return Release{}, err
			}
			b.Calibration = next
		case "INVALIDATE":
			b.Calibration.Until = min(b.Calibration.Until, now)
			b.Calibration.Revision++
		case "WITHDRAW":
			var prior planner.Calibration
			if err := tx.Read("inputs/"+domain+j.Manifest.Calibration, &prior); err != nil {
				return Release{}, err
			}
			baseline := b.Snapshot
			baseline.Revision = j.Manifest.Revision
			if model.Hash(prior) != j.Manifest.Calibration || model.Hash(baseline) != j.Manifest.Snapshot || m.Policy != j.Manifest.Policy {
				return Release{}, model.Fail(409, "stale-calibration")
			}
			prior.Revision = m.CalibrationVersion + 1
			b.Calibration = prior
		}
		if r.Action != "INVALIDATE" && (now < b.Snapshot.AsOf || now >= b.Until() || !b.Snapshot.Complete) {
			return Release{}, model.Fail(409, "stale-calibration")
		}
		b.Snapshot.Revision++
		published, err := control.PublishInTx(tx, b)
		if err != nil {
			return Release{}, err
		}
		out := Release{RequestID: r.RequestID, Action: r.Action, Actor: a.Subject, At: now, Manifest: published}
		j.Version++
		j.Releases = append(j.Releases, out)
		save(tx, key, j)
		return out, nil
	})
}
