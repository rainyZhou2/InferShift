package control

import (
	"cmp"
	"context"
	"infershift/internal/model"
	"infershift/internal/store"
	"regexp"
	"slices"
	"strings"
)

func orderPlans(a, b Summary) int {
	return cmp.Or(cmp.Compare(b.Created, a.Created), cmp.Compare(a.ID, b.ID))
}

type PlanPage struct {
	Plans []Summary
	Next  string
}

var planCursor = regexp.MustCompile("^[0-9]{16}/[a-z0-9][a-z0-9-]{0,62}$")

func (s *Service) Plans(ctx context.Context, a Identity, after, state, id string) (PlanPage, error) {
	out := PlanPage{Plans: []Summary{}}
	if id != "" {
		if !model.ID.MatchString(id) {
			return out, model.Fail(400, "invalid-id")
		}
		p, err := store.Get[Plan](ctx, s.DB, "plans/"+a.domain()+id)
		if err != nil {
			return out, err
		}
		if state == "" || p.State == state {
			out.Plans = append(out.Plans, p.summary())
		}
		return out, nil
	}
	if after != "" && !planCursor.MatchString(after) {
		return out, model.Fail(400, "invalid-cursor")
	}
	if state != "" && !slices.Contains([]string{"PENDING", "PROPOSED", "APPROVED", "RESERVED", "APPLYING", "VERIFYING", "COMMITTED", "HOLD", "COMPENSATING", "REVOKED", "EXPIRED", "BLOCKED", "UNKNOWN"}, state) {
		return out, model.Fail(400, "invalid-state")
	}
	prefix := "recent/" + a.domain()
	keys, err := s.DB.Scan(ctx, prefix, prefix+after, 251)
	if err != nil {
		return out, err
	}
	for batch := range slices.Chunk(keys[:min(250, len(keys))], 50) {
		rows, err := store.Many[Summary](ctx, s.DB, "", batch)
		if err != nil {
			return out, err
		}
		for _, k := range batch {
			v, ok := rows[k]
			if !ok {
				return out, model.Fail(503, "incomplete-plans")
			}
			if state == "" || v.State == state {
				out.Plans = append(out.Plans, v)
			}
			if len(out.Plans) == 50 || k == keys[min(250, len(keys))-1] {
				if k != keys[len(keys)-1] {
					out.Next = strings.TrimPrefix(k, prefix)
				}
				return out, nil
			}
		}
	}
	return out, nil
}

func (s *Service) reservations(ctx context.Context, a Identity) (map[string]Summary, error) {
	prefix := "reserved/" + a.domain()
	out := map[string]Summary{}
	cursor := ""
	for {
		keys, err := s.DB.Scan(ctx, prefix, cursor, 96)
		if err != nil {
			return nil, err
		}
		values, err := store.Many[Summary](ctx, s.DB, "", keys)
		if err != nil {
			return nil, err
		}
		for _, v := range values {
			out[v.ID] = v
		}
		if len(keys) < 96 {
			return out, nil
		}
		cursor = keys[len(keys)-1]
	}
}
