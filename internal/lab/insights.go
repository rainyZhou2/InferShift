package lab

import (
	"context"
	"fmt"
	"time"

	"infershift/internal/control"
	"infershift/internal/insights"
	"infershift/internal/store"
)

func SeedInsights(ctx context.Context, s *control.Service) error {
	clusters, err := s.Fleet().List(ctx, admin.Domain)
	if err != nil {
		return err
	}
	a := control.Identity{Tenant: "team", Scope: "chat-prod", Subject: admin.Subject, Role: admin.Role}
	obs := control.Identity{Tenant: a.Tenant, Scope: a.Scope, Subject: source.Subject, Role: source.Role}
	for i, c := range clusters {
		if c.Source != source.Subject || len(c.History) < 2 {
			continue
		}
		rows := c.History
		clock := &control.Service{DB: s.DB, Now: func() time.Time { return time.Unix(rows[0].At, 0) }}
		if _, err := insights.SetRate(ctx, clock, a, insights.RateChange{RequestID: "price-" + c.ID, Cluster: c.ID, MicrosPerGPUHour: 12000000 + int64(i)*500000}); err != nil {
			return err
		}
		err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
			for j := range rows {
				c.History = rows[:j+1]
				if err := insights.Archive(tx, admin.Domain, c); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		for j := 1; j < len(rows); j++ {
			prev := rows[j-1]
			count := prev.RPS * (rows[j].At - prev.At)
			if count <= 0 || prev.At < c.Changed {
				continue
			}
			u := insights.Usage{RequestID: fmt.Sprintf("usage-%s-%d", c.ID, j), Cluster: c.ID, Version: c.Version, Start: prev.At, End: rows[j].At, Models: []insights.Tokens{{Model: "model-1", Input: count * 480, Output: count * 90}, {Model: "model-2", Input: count * 120, Output: count * 30}}}
			if _, err := insights.Meter(ctx, s, obs, u); err != nil {
				return err
			}
		}
	}
	return nil
}
