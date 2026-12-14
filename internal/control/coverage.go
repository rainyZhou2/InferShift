package control

import (
	"context"
	"slices"
	"strings"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
)

type Group struct {
	Route                                 string
	Samples, Delivered, Joint, TTFT, TPOT int64
}
type Requirements struct {
	ID, Digest                                   string
	Applied, NextEnd, TTFTms, TPOTms, MinSamples int64
	Groups                                       []string
}

func (p Plan) requirements() Requirements {
	r := Requirements{ID: p.ID, Digest: model.Hash(p.Decision), Applied: p.Applied, NextEnd: max(p.Applied, p.LastWindow) + planner.WindowSec, TTFTms: p.Policy.TTFTms, TPOTms: p.Policy.TPOTms, MinSamples: p.Policy.MinSamples}

	for _, l := range p.Decision.Steps[0].Limits {
		r.Groups = append(r.Groups, l.Route())
	}
	for _, c := range p.Policy.Classes {
		r.Groups = append(r.Groups, "protected/"+c.Name)
	}
	slices.Sort(r.Groups)
	return r
}

func (s *Service) Requirements(ctx context.Context, a Identity, id string) (Requirements, error) {
	if a.Role != "observer" || !model.ID.MatchString(id) {
		return Requirements{}, model.Fail(403, "forbidden")
	}
	p, err := store.Get[Plan](ctx, s.DB, "plans/"+a.domain()+id)
	if err != nil {
		return Requirements{}, err
	}
	if p.Policy.Observer != "" && p.Policy.Observer != a.Subject {
		return Requirements{}, model.Fail(403, "forbidden")
	}
	if p.Applied <= 0 || len(p.Decision.Steps) == 0 {
		return Requirements{}, model.Fail(409, "invalid-state")
	}
	return p.requirements(), nil
}
func (w Window) covers(p Plan, now int64) bool {
	if p.Policy.Observer == "" && len(w.Groups) == 0 {
		return true
	}
	r := p.requirements()
	if !model.Digest.MatchString(w.SourceDigest) || w.Watermark < w.End || w.Watermark > now || w.End != r.NextEnd || len(w.Groups) != len(r.Groups) {
		return false
	}
	var samples, delivered, ttft, tpot int64
	for i, g := range w.Groups {
		if g.Route != r.Groups[i] || g.Samples < r.MinSamples || g.Samples > 1e9 || g.Delivered != g.Samples || g.Joint != g.Samples || g.TTFT < 1 || g.TTFT > r.TTFTms || g.TPOT < 0 || g.TPOT > r.TPOTms {
			return false
		}
		for _, c := range p.Policy.Classes {
			if c.Output > 1 && g.TPOT == 0 && strings.HasSuffix(g.Route, "/"+c.Name) {
				return false
			}
		}
		samples += g.Samples
		delivered += g.Delivered
		ttft = max(ttft, g.TTFT)
		tpot = max(tpot, g.TPOT)
	}
	return samples == w.Samples && delivered == w.Delivered && ttft == w.TTFT && tpot == w.TPOT
}
