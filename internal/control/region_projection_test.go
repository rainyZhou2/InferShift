package control

import (
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"testing"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestLargeRegionProjectionBindsWholePlanAndLivePermit(t *testing.T) {
	ctx := t.Context()
	db := &testutil.Memory{}
	b, e := testutil.Fixture(t)
	b.Snapshot.Pools = nil
	b.Policy.Guarded, e.AtomicShards, e.Mode = true, true, "Guarded"
	b.Policy.Regional = map[string]string{}
	p := Plan{ID: "plan", Domain: "team/chat-prod/", Version: 2, State: "PROPOSED", Expires: 360, Config: map[string]string{}, Charges: map[string]int64{"shared": 2000}}
	p.Decision = model.Decision{Mode: "Guarded", Verdict: "CANDIDATE", PlanID: p.ID, AtomicDigest: model.Hash("shards"), Steps: []model.Step{{}}}
	for i := range 2000 {
		pool, ingress := fmt.Sprintf("p-%d", i), fmt.Sprintf("gw-%d", i/20)
		b.Policy.Regional[ingress] = "executor-" + ingress
		b.Snapshot.Pools = append(b.Snapshot.Pools, planner.Pool{ID: pool, Ingress: ingress, Config: "base", Zone: "idc-c", Model: "model-1"})
		l := model.Limit{Ingress: ingress, Pool: pool, Class: "chat", InFlight: 3, RPS: 2, Retry: 1, Bottleneck: "KV"}
		p.Decision.Steps[0].Limits = append(p.Decision.Steps[0].Limits, l)
		p.Config[l.Route()] = "base"
	}
	p.Request, p.Policy = testutil.Bind(b, e), b.Policy
	current := Manifest{Snapshot: p.Request.Snapshot, Calibration: p.Request.Calibration, Policy: p.Request.Policy}
	if err := store.Update(ctx, db, func(tx *store.Tx) error {
		tx.Put("current/"+p.Domain, current)
		tx.Put("inputs/"+p.Domain+p.Request.Snapshot, b.Snapshot)
		if err := prepareRegions(tx, p, b.Snapshot); err != nil {
			return err
		}
		saveRegionState(tx, p)
		tx.Put("plans/"+p.key(), p)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	read := func(actor string, at int64) (RegionProjection, error) {
		t.Helper()
		var out RegionProjection
		err := store.Update(ctx, db, func(tx *store.Tx) error {
			var err error
			var found bool
			out, found, err = ReadRegionProjection(tx, p.Domain, p.ID, "gw-88", actor, at)
			if err == nil && !found {
				t.Fatal("missing local projection")
			}
			return err
		})
		return out, err
	}
	if _, err := read("executor-gw-87", 100); err == nil {
		t.Fatal("foreign executor obtained local limits")
	}
	actor := "executor-gw-88"
	v, err := read(actor, 100)
	if err != nil || v.Permit != nil || v.Applied != 0 || len(v.Bindings) != 20 || v.Bindings[0].Limit.Pool != "p-1760" || v.Bindings[19].Limit.Pool != "p-1779" || v.RPS != 6000 || v.InFlight != 6000 {
		t.Fatal(v, err)
	}
	p.State, p.Applied, p.QuotaTracked, p.Reserved = "VERIFYING", 100, true, true
	commit := groupCommit{Plan: model.Hash(p.Decision), Resources: model.Hash(p.Charges), Cells: p.routes()}
	for _, l := range p.Decision.Steps[0].Limits {
		p.Commands = append(p.Commands, authority.Payload{Audience: l.Ingress, Trust: 1, Limits: []model.Limit{l}})
		commit.Grants = append(commit.Grants, model.Hash(l))
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	permit := authority.Permit{Plan: model.Hash(p.Decision), Atomic: p.Decision.AtomicDigest, Resources: model.Hash(p.Charges), Trust: 1, Group: model.Hash(commit), Until: 108}.Sign(key)
	save := func(group string) {
		t.Helper()
		p.Version++
		if err := store.Update(ctx, db, func(tx *store.Tx) error {
			saveRegionState(tx, p)
			tx.Put("plans/"+p.key(), p)
			tx.Put("regional-group/"+p.key(), group)
			tx.Put("activation/"+p.key(), commit)
			tx.Put("atomic-live/"+p.key(), permit)
			tx.Put("current/"+p.Domain, current)
			tx.Put("inputs/"+p.Domain+p.Request.Snapshot, b.Snapshot)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	all := p.Commands
	p.Commands = p.Commands[:len(p.Commands)-1]
	save(permit.Group)
	if _, err := read(actor, 101); err == nil {
		t.Fatal("incomplete command set")
	}
	p.Commands = all
	save(model.Hash("unrelated"))
	if _, err := read(actor, 101); err == nil {
		t.Fatal("partial activation")
	}
	save(permit.Group)
	v, err = read(actor, 101)
	if err != nil || v.Permit == nil || *v.Permit != permit || v.Version != p.Version {
		t.Fatal("missing permit", err)
	}
	if _, err := read(actor, 108); err == nil {
		t.Fatal("expired permit")
	}
	for _, prefix := range []string{"plans/", "activation/"} {
		if err := store.Update(ctx, db, func(tx *store.Tx) error {
			tx.Put(prefix+p.key(), "changed")
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := read(actor, 101); err == nil {
			t.Fatal("stale projection after independent change to", prefix)
		}
		save(permit.Group)
	}
	if err := store.Update(ctx, db, func(tx *store.Tx) error {
		tx.Delete("inputs/" + p.Domain + p.Request.Snapshot)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := read(actor, 101); err == nil {
		t.Fatal("projection ignored missing approved snapshot")
	}
	current.Snapshot = model.Hash("replacement")
	save(permit.Group)
	if _, err := read(actor, 101); err == nil {
		t.Fatal("stale snapshot")
	}
	current.Snapshot = p.Request.Snapshot
	p.State = "HOLD"
	save(permit.Group)
	if _, err := read(actor, 101); err == nil {
		t.Fatal("held plan")
	}
}
