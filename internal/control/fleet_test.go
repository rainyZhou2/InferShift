package control

import (
	registry "infershift/internal/fleet"
	"infershift/internal/model"
	"testing"
)

func (r *rig) enroll(t *testing.T, only ...string) {
	t.Helper()
	a := user("operator").FleetActor()
	a.Domain = r.b.Tenant + "/" + r.b.Scope + "/"
	for _, p := range r.b.Snapshot.Pools {
		if len(only) > 0 && p.ID != only[0] {
			continue
		}
		cmd := registry.Command{Action: "REGISTER", RequestID: model.NewID(), Config: registry.Config{ID: p.ID, Name: p.ID, Pool: p.ID, Engine: p.Key, Region: p.Zone, Source: "observer"}, Rules: registry.Thresholds{Util: 90, KV: 90, TTFT: 1000, TPOT: 50}}
		if _, err := r.Fleet().Command(t.Context(), a, cmd); err != nil {
			t.Fatal(err)
		}
		r.heartbeat(t)
		cmd.Action = "ACTIVATE"
		cmd.RequestID = model.NewID()
		cmd.Version = 1
		if _, err := r.Fleet().Command(t.Context(), a, cmd); err != nil {
			t.Fatal(err)
		}
	}
}
func (r *rig) heartbeat(t *testing.T) {
	t.Helper()
	a := user("observer").FleetActor()
	a.Domain = r.b.Tenant + "/" + r.b.Scope + "/"
	rows, err := r.Fleet().List(t.Context(), a.Domain)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range rows {
		if _, err := r.Fleet().Report(t.Context(), a, registry.Report{RequestID: model.NewID(), ID: c.ID, Version: c.Version, Sample: registry.Sample{At: r.now.Unix(), Healthy: true, GPUs: 8, Peers: []string{}}}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNoGuardedQuotaForUnregisteredPools(t *testing.T) {
	r := baseRig(t)
	ctx := t.Context()
	if _, err := r.Evaluate(ctx, user("sre"), r.e); err != nil {
		t.Fatal(err)
	}
	keys, err := r.DB.Scan(ctx, "plan/", "", 2)
	if err != nil || len(keys) != 1 {
		t.Fatal(keys, err)
	}
	if err := r.Compute(ctx, keys[0][len("plan/"):]); err != nil {
		t.Fatal(err)
	}
	if p := r.load(t, r.e.RequestID); p.State == "PROPOSED" {
		t.Fatal(p.State)
	}
}

func TestManagedPoolDrainHoldsReservations(t *testing.T) {
	r := baseRig(t)
	r.enroll(t, "chat-c")
	ctx := t.Context()
	s := r.Fleet()
	observer := user("observer").FleetActor()
	cmd := registry.Command{Config: registry.Config{ID: "east", Name: "east", Region: "east", Engine: "vllm", Pool: "chat-b", Source: observer.Subject}, Rules: registry.Thresholds{Util: 80, KV: 80, TTFT: 500, TPOT: 45}}
	change := func(action string) {
		t.Helper()
		cmd.Action = action
		cmd.RequestID = model.NewID()
		out, err := s.Command(ctx, user("operator").FleetActor(), cmd)
		if err != nil {
			t.Fatal(err)
		}
		cmd.Version = out.Version
	}
	change("REGISTER")
	for _, l := range r.propose(t, "before").Decision.Steps[0].Limits {
		if l.Pool == "chat-b" {
			t.Fatal("inactive pool")
		}
	}
	_, err := s.Report(ctx, observer, registry.Report{RequestID: "report", ID: "east", Version: 1, Sample: registry.Sample{At: r.now.Unix(), GPUs: 8, Healthy: true, Peers: []string{}}})
	if err != nil {
		t.Fatal(err)
	}
	change("ACTIVATE")
	p := r.apply(t)
	used := r.budget(t)
	change("DRAIN")
	if err := r.Watch(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	if r.load(t, "first").State != "HOLD" || used == 0 || r.budget(t) != used {
		t.Fatal("missing hold or premature budget release")
	}
}
