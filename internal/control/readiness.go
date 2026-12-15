package control

import (
	"context"
	"errors"
	"strings"

	"infershift/internal/model"
	"infershift/internal/store"
)

type PlanCheck struct {
	ID, State, Window   string
	AgeSec, ReadbackSec int64
	Routes, Covered     int
	VerifiedUntil       int64 `json:",omitempty"`
	Regional, Serving   bool
}
type Readiness struct {
	Jobs      []JobStatus
	JobsReady bool
	At        int64
	Plans     []PlanCheck
	Next      string
}

func (s *Service) Readiness(ctx context.Context, a Identity, after string) (Readiness, error) {
	out := Readiness{At: s.Now().Unix(), Plans: []PlanCheck{}}
	prefix := "reserved/" + a.domain()
	if after != "" {
		if !model.ID.MatchString(after) {
			return out, model.Fail(400, "invalid-cursor")
		}
		after = prefix + after
	}
	if err := s.jobHealth(ctx, &out); err != nil {
		return out, err
	}
	keys, err := s.DB.Scan(ctx, prefix, after, 33)
	if err != nil {
		return out, err
	}
	if len(keys) > 32 {
		keys = keys[:32]
		out.Next = strings.TrimPrefix(keys[31], prefix)
	}
	for _, key := range keys {
		var row PlanCheck
		err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
			var p Plan
			if err := tx.Read("plans/"+strings.TrimPrefix(key, "reserved/"), &p); err != nil {
				return err
			}
			row = PlanCheck{}
			if !p.Reserved {
				return nil
			}
			row = PlanCheck{ID: p.ID, State: p.State, AgeSec: -1, ReadbackSec: -1, Window: "INACTIVE", Regional: len(p.Policy.Regional) > 0}
			if p.StateSince > 0 {
				row.AgeSec = max(0, s.Now().Unix()-p.StateSince)
			}
			if p.IssuedAt > 0 && p.Applied >= p.IssuedAt {
				row.ReadbackSec = p.Applied - p.IssuedAt
			}
			if p.State == "VERIFYING" || p.State == "COMMITTED" {
				row.Window = "MISSING"
				if p.LastWindow > 0 {
					row.Window = "FRESH"
					if s.Now().Unix() >= p.TelemetryUntil() {
						row.Window = "STALE"
					}
				}
			}
			if len(p.Decision.Steps) == 0 {
				return nil
			}
			row.Routes = len(p.Decision.Steps[0].Limits)
			if row.Window == "INACTIVE" || !row.Regional || p.Applied <= 0 || s.Now().Unix() >= p.Expires {
				return nil
			}
			if s.StrictObservations {
				live, err := s.liveDistribution(tx, p)
				if err == nil {
					row.Covered = row.Routes - len(live.Unavailable)
					row.VerifiedUntil = live.Until
					row.Serving = row.Covered == row.Routes && out.JobsReady && p.State == "COMMITTED" && row.Window == "FRESH" && row.ReadbackSec >= 0
					return nil
				}
				var f *model.Fault
				if errors.Is(err, store.Missing) || errors.As(err, &f) && !f.Retryable {
					return nil
				}
				return err
			}
			if err := s.fresh(tx, p); err != nil {
				var f *model.Fault
				if errors.Is(err, store.Missing) || errors.As(err, &f) && !f.Retryable {
					return nil
				}
				return err
			}
			var paths pathSet
			if err := p.readPaths(tx, &paths); err != nil {
				return err
			}
			for ingress, routes := range p.routes() {
				if paths[ingress].Serving && paths[ingress].At >= p.Applied {
					row.Covered += len(routes)
				}
			}
			// Non-strict runs can report path coverage but cannot attest a live lease.
			return nil
		})
		if err != nil {
			return out, err
		}
		if row.ID != "" {
			out.Plans = append(out.Plans, row)
		}
	}
	now := s.Now().Unix()
	for i := range out.Plans {
		if out.Plans[i].VerifiedUntil <= now {
			out.Plans[i].Serving = false
		}
	}
	return out, nil
}
