package control

import (
	"context"
	"errors"

	registry "infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
)

type ShadowReport struct {
	RequestID, Cluster, Snapshot, SourceDigest string
	Generation, End, Watermark                 int64
	Classes                                    []planner.ObservedLoad
}

func (v ShadowReport) valid(c registry.Cluster, now int64) bool {
	return c.Generation == v.Generation && c.State == "ACTIVE" && c.Ready(now) && v.End >= c.Changed && v.End <= v.Watermark && v.Watermark <= now && now-v.End <= 60
}

func (s *Service) Shadow(ctx context.Context, a Identity, v ShadowReport) (model.Operation, error) {
	if a.Role != "observer" {
		return model.Operation{}, model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(v.Cluster) || !model.ID.MatchString(v.RequestID) || !model.Digest.MatchString(v.SourceDigest) || !model.Digest.MatchString(v.Snapshot) {
		return model.Operation{}, model.Fail(400, "invalid-shadow")
	}
	hash := model.Hash(v)
	return s.submit(ctx, a, "shadow", v.RequestID, hash, true, func(tx *store.Tx) (model.Operation, error) {
		var c registry.Cluster
		d := a.domain()
		if err := tx.Read("fleet/"+d+v.Cluster, &c); err != nil {
			return model.Operation{}, err
		}
		if c.Source != a.Subject {
			return model.Operation{}, model.Fail(403, "wrong-observer")
		}
		var m Manifest
		if err := tx.Read("current/"+d, &m); err != nil {
			return model.Operation{}, err
		}
		var policy planner.Policy
		if err := tx.Read("inputs/"+d+m.Policy, &policy); err != nil {
			return model.Operation{}, err
		}
		k := "shadow/" + d + v.Cluster
		var last ShadowReport
		if err := tx.Read(k, &last); err != nil && !errors.Is(err, store.Missing) {
			return model.Operation{}, err
		}
		if v.Snapshot != m.Snapshot || !v.valid(c, s.Now().Unix()) || v.End < last.End+planner.WindowSec || v.Watermark < last.Watermark {
			return model.Operation{}, model.Fail(409, "stale-shadow")
		}
		if !policy.Covers(v.Classes) {
			return model.Operation{}, model.Fail(422, "shadow-out-of-domain")
		}
		op := model.Operation{ID: model.NewID(), Version: v.End, State: "OBSERVED", Evidence: hash}
		tx.Put(k, v)
		tx.Put("ops/"+d+op.ID, op)
		return op, nil
	})
}

func (s *Service) bindShadow(tx *store.Tx, p Plan, result *planner.Result) error {
	cluster := p.Request.ShadowSource
	missing := func() error { *result = planner.Unknown(p.Request, p.ID, s.Now(), "shadow-missing"); return nil }
	if cluster == "" {
		return missing()
	}
	var v ShadowReport
	var c registry.Cluster
	for k, dst := range map[string]any{"shadow/": &v, "fleet/": &c} {
		if err := tx.Read(k+p.Domain+cluster, dst); errors.Is(err, store.Missing) {
			return missing()
		} else if err != nil {
			return err
		}
	}
	if v.Snapshot != p.Request.Snapshot || v.Cluster != cluster || !v.valid(c, s.Now().Unix()) {
		return missing()
	}
	result.AttachShadow(planner.ShadowEvidence{Cluster: cluster, Generation: v.Generation, SourceDigest: v.SourceDigest, End: v.End, Watermark: v.Watermark, Classes: v.Classes})
	return nil
}
