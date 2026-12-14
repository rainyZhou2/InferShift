package lab

import (
	"context"

	"infershift/internal/compute"
	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/routing"
)

func SeedRouting(ctx context.Context, s *control.Service) error {
	c := routing.Catalog{Service: s, Live: compute.Live, Scheduler: routing.NewScheduler()}
	a := control.Identity{Tenant: "team", Scope: "chat-prod", Role: admin.Role, Subject: admin.Subject}
	p := routing.Policy{Strategy: "hybrid", TTFTms: 1000, TPOTms: 50, MaxKV: 88, QueueMS: 250, AllowPD: true, CrossCloud: true, CrossRegion: true}
	for i, x := range sites {
		cloud := "private"
		if i%2 == 1 {
			cloud = "public"
		}
		p.Sites = append(p.Sites, routing.Site{Cluster: x.id, Cloud: cloud, Zone: x.region, RTTms: 5 + int64(i)*17, MicrosPerK: 1800 - int64(i)*110, TransferMS: 8})
	}
	if _, err := c.Configure(ctx, a, routing.Change{RequestID: model.NewID(), Policy: p}); err != nil {
		return err
	}
	return TickRouting(ctx, s)
}

func TickRouting(ctx context.Context, s *control.Service) error {
	targets, err := compute.Live(ctx, s, admin.Domain)
	if err != nil {
		return err
	}
	c := routing.Catalog{Service: s, Live: compute.Live, Scheduler: routing.NewScheduler()}
	a := control.Identity{Tenant: "team", Scope: "chat-prod", Subject: source.Subject, Role: source.Role}
	now := s.Now().Unix()
	for i, t := range targets {
		if t.Model != "chat" {
			continue
		}
		signal := routing.Signal{At: now, Tokens: (now/5+int64(i)*17)%120*400 + 1200}
		if t.Cluster == "shanghai-01" && t.Stage != "decode" {
			signal.Prefix = "shared"
			signal.PrefixTokens = 480
		}
		if _, err := c.Report(ctx, a, routing.Observation{RequestID: model.NewID(), Target: t.ID, Revision: t.Revision, Signal: signal}); err != nil {
			return err
		}
	}
	return nil
}
