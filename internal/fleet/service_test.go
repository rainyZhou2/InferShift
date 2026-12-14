package fleet

import (
	"sync"
	"testing"
	"time"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

var admin = Actor{"tenant/site/", "admin", "operator"}
var reporter = Actor{admin.Domain, "collector", "observer"}

func register() Command {
	return Command{RequestID: "register", Action: "REGISTER", Config: Config{ID: "east", Name: "东区", Region: "region", Engine: "engine", Pool: "pool", Source: "collector"}, Rules: Thresholds{85, 85, 500, 40}}
}
func check(t *testing.T, err error, code string) {
	t.Helper()
	if err == nil && code != "" || err != nil && err.Error() != code {
		t.Fatalf("want %q got %v", code, err)
	}
}
func TestLifecycleAndEvidence(t *testing.T) {
	ctx := t.Context()
	now := int64(1000)
	s := Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(now, 0) }}
	cmd := register()
	command := func(action, code string) {
		t.Helper()
		cmd.Action = action
		cmd.RequestID = model.NewID()
		result, err := s.Command(ctx, admin, cmd)
		check(t, err, code)
		if err == nil {
			cmd.Version = result.Version
		}
	}
	m := Sample{GPUs: 8, Healthy: true, Peers: []string{}, Util: 97}
	report := func(a Actor, code string) {
		t.Helper()
		m.At = now
		_, err := s.Report(ctx, a, Report{model.NewID(), "east", cmd.Version, m})
		check(t, err, code)
	}
	cluster := func() Cluster {
		t.Helper()
		rows, err := s.List(ctx, admin.Domain)
		if err != nil || len(rows) != 1 {
			t.Fatal(rows, err)
		}
		return rows[0]
	}
	gate := func(code string) {
		t.Helper()
		err := store.Update(ctx, s.DB, func(tx *store.Tx) error { return Check(tx, admin.Domain, []model.Limit{{Pool: "pool"}}, now) })
		check(t, err, code)
	}
	command("REGISTER", "")
	gate("pool-not-active")
	command("ACTIVATE", "heartbeat-required")
	report(Actor{admin.Domain, "other", "observer"}, "wrong-observer")
	report(admin, "forbidden")
	report(reporter, "")
	report(reporter, "")
	m.Active = 1
	report(reporter, "stale-sample")
	command("ACTIVATE", "")
	gate("")
	c := cluster()
	if len(c.History) != 1 || len(c.Alarms) != 1 || c.Alarms[0].Kind != "GPU" {
		t.Fatal(c)
	}
	cmd.AlarmID = c.Alarms[0].ID
	command("ACK", "")
	command("ACK", "alarm-changed")
	if cluster().Alarms[0].AckBy != "admin" {
		t.Fatal("ack")
	}
	now += Freshness
	gate("pool-not-active")
	for range 2 {
		check(t, s.Sweep(ctx), "")
	}
	if len(cluster().Alarms) != 2 || cluster().Alarms[1].Kind != "OFFLINE" {
		t.Fatal(cluster())
	}
	m.Util = 20
	report(reporter, "")
	for _, a := range cluster().Alarms {
		if a.Resolved != now {
			t.Fatal(a)
		}
	}
	command("DRAIN", "")
	gate("pool-not-active")
	command("MAINTAIN", "drain-unconfirmed")
	now++
	m.Drained = true
	report(reporter, "invalid-sample")
	m.Active = 0
	report(reporter, "")
	budget := func(used int64) {
		check(t, store.Update(ctx, s.DB, func(tx *store.Tx) error {
			tx.Put("ledger/pool-rate/pool", planner.Budget{Used: used})
			return nil
		}), "")
	}
	budget(1)
	command("MAINTAIN", "budget-active")
	budget(0)
	command("MAINTAIN", "")
	command("RETIRE", "drain-unconfirmed")
	now++
	report(reporter, "")
	command("RETIRE", "")
	command("ACTIVATE", "retired")
	report(reporter, "stale-version")
	if cluster().State != "RETIRED" {
		t.Fatal(cluster())
	}
	other, err := s.List(ctx, "tenant/site-b/")
	if err != nil || len(other) != 0 {
		t.Fatal(other, err)
	}
}
func TestConcurrencyAndRoles(t *testing.T) {
	ctx := t.Context()
	s := Service{DB: &testutil.Memory{}, Now: time.Now}
	cmd := register()
	_, err := s.Command(ctx, Actor{admin.Domain, "oncall", "sre"}, cmd)
	check(t, err, "forbidden")
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			out, err := s.Command(ctx, admin, cmd)
			if err != nil || out.Version != 1 {
				t.Error(out, err)
			}
		})
	}
	wg.Wait()
	cmd.Config.Name = "west"
	_, err = s.Command(ctx, admin, cmd)
	check(t, err, "idempotency-conflict")
	cmd.RequestID = "new"
	cmd.Action = "EDIT"
	_, err = s.Command(ctx, admin, cmd)
	check(t, err, "stale-version")
	cmd.Action = "REGISTER"
	cmd.Config.ID = "west"
	_, err = s.Command(ctx, admin, cmd)
	check(t, err, "pool-bound")
	keys, err := s.DB.Scan(ctx, "fleet-audit/", "", 20)
	if err != nil || len(keys) != 1 {
		t.Fatal(keys, err)
	}
}
