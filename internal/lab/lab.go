package lab

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"os"
	"time"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/testutil"
)

type Auth struct{}

func (Auth) Authenticate(r *http.Request) (control.Identity, error) {
	role := "operator"
	subject := "local"
	if r.URL.Path == "/v1/evaluations" {
		role = "sre"
		subject = "local-sre"
	}
	return control.Identity{Tenant: "team", Scope: "chat-prod", Subject: subject, Role: role}, nil
}

type site struct {
	name, id, region, pool, engine string
	lat, lon, gpus, util, rps      int64
	peers                          []string
}

var sites = []site{
	{"上海", "shanghai-01", "cn-east", "chat-b", "vllm", 31230, 121470, 512, 78, 5360, []string{"singapore-01", "tokyo-01", "frankfurt-01"}},
	{"新加坡", "singapore-01", "ap-south", "chat-c", "sglang", 1350, 103820, 384, 68, 3940, []string{"sydney-01", "frankfurt-01"}},
	{"东京", "tokyo-01", "ap-northeast", "tokyo", "vllm", 35670, 139650, 256, 92, 2900, []string{"san-jose-01"}},
	{"法兰克福", "frankfurt-01", "eu-central", "fra", "vllm", 50110, 8680, 256, 64, 2050, []string{"virginia-01"}},
	{"圣何塞", "san-jose-01", "us-west", "sjc", "sglang", 37330, -121890, 384, 73, 3390, []string{"virginia-01"}},
	{"弗吉尼亚", "virginia-01", "us-east", "iad", "vllm", 38950, -77450, 256, 56, 1690, []string{"sao-paulo-01"}},
	{"圣保罗", "sao-paulo-01", "sa-east", "gru", "sglang", -23550, -46630, 128, 48, 920, []string{"frankfurt-01"}},
	{"悉尼", "sydney-01", "ap-southeast", "syd", "vllm", -33860, 151200, 128, 62, 1050, []string{"tokyo-01"}},
}

func sample(i int, ts int64, drain bool) fleet.Sample {
	c := sites[i]
	phase := float64(ts)/17 + float64(i)*1.9
	wave := math.Sin(phase)*.55 + math.Cos(phase*2.3)*.45
	m := fleet.Sample{At: ts, GPUs: c.gpus, Util: c.util + int64(5*wave), RPS: c.rps + int64(480*wave), KV: c.util - 9, TTFT: 250 + c.util*3 + int64(80*wave), TPOT: 24 + int64(i), Active: c.rps / 12, Healthy: true, Peers: c.peers}
	if i == 1 {
		m.TTFT = 1200 + int64(150*wave)
	}
	if i == 4 {
		m.KV = 91
	}
	if drain {
		m.Active = 0
		m.RPS = 0
		m.Drained = true
		m.Util = 0
		m.KV = 0
		m.TTFT = 0
		m.TPOT = 0
	}
	return m
}

var admin = fleet.Actor{Domain: "team/chat-prod/", Subject: "local", Role: "operator"}
var source = fleet.Actor{Domain: admin.Domain, Subject: "lab-agent", Role: "observer"}

func Seed(ctx context.Context) (*control.Service, error) {
	var b planner.Bundle
	raw, err := os.ReadFile("examples/control/bundle.json")
	if err != nil {
		return nil, err
	}
	if err = model.Decode(raw, &b); err != nil {
		return nil, err
	}
	now := time.Now().Unix()
	s := &control.Service{DirectoryOwners: map[string]string{"team": "chat-prod/local"}, DB: &testutil.Memory{}, Now: time.Now, Limit: 30}
	b.Snapshot.AsOf = now
	b.Policy.AgeSec = 3600
	b.Calibration.Until = now + 3600
	b.Snapshot.Pools[0].Prefix["chat"][0].Until = now + 3600
	if _, err := control.Publish(ctx, s.DB, b); err != nil {
		return nil, err
	}
	for i, x := range sites {
		ts := now - 300
		f := fleet.Service{DB: s.DB, Now: func() time.Time { return time.Unix(ts, 0) }}
		config := fleet.Config{ID: x.id, Region: x.region, Name: x.name, Pool: x.pool, Engine: x.engine, LatE3: x.lat + 90000, LonE3: x.lon + 180000, Source: source.Subject}
		cmd := fleet.Command{Action: "REGISTER", RequestID: model.NewID(), Config: config, Rules: fleet.Thresholds{Util: 85, KV: 85, TTFT: 1000, TPOT: 50}}
		if _, err := f.Command(ctx, admin, cmd); err != nil {
			return nil, err
		}
		v := int64(1)
		for j := range 60 {
			ts += 5
			m := sample(i, ts, false)
			if i == 1 && j < 57 {
				m.TTFT = 600
			}
			if i == 4 && j < 40 {
				m.KV = 58
			}
			if i == 2 && j < 28 {
				m.Util = 73
			}
			if _, err := f.Report(ctx, source, fleet.Report{RequestID: model.NewID(), ID: x.id, Version: v, Sample: m}); err != nil {
				return nil, err
			}
			if j == 0 {
				cmd.Action = "ACTIVATE"
				cmd.Version = v
				cmd.RequestID = model.NewID()
				if _, err := f.Command(ctx, admin, cmd); err != nil {
					return nil, err
				}
				v++
			}
		}
	}
	return s, nil
}

func Tick(ctx context.Context, s *control.Service) error {
	clusters, err := s.Fleet().List(ctx, admin.Domain)
	if err != nil {
		return err
	}
	now := s.Now().Unix()
	for _, c := range clusters {
		if c.Source != source.Subject || c.State == "RETIRED" || c.Latest().At >= now {
			continue
		}
		m := fleet.Sample{At: now, Healthy: true, GPUs: 8, Peers: []string{}, Drained: true}
		for i, x := range sites {
			if x.id == c.ID {
				m = sample(i, now, c.State != "ACTIVE")
				break
			}
		}
		if _, err := s.Fleet().Report(ctx, source, fleet.Report{RequestID: model.NewID(), ID: c.ID, Version: c.Version, Sample: m}); err != nil {
			return fmt.Errorf("lab sample: %w", err)
		}
	}
	return nil
}
