package control

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"infershift/internal/authority"
	"infershift/internal/gateway"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func atomicSetup(t *testing.T, backend func(string) store.Backend) (*rig, Plan) {
	t.Helper()
	return atomicGroup(t, backend, false)
}
func atomicGroup(t *testing.T, backend func(string) store.Backend, wide bool) (*rig, Plan) {
	t.Helper()
	r := baseRig(t)
	if backend != nil {
		r.DB = backend("control")
	}
	r.StrictObservations = true
	b := r.b
	b.Snapshot.Revision++
	b.Policy.Revision++
	b.Policy.Regional = map[string]string{}
	b.Policy.Upstream = "front"
	b.Policy.AllowStatic = true
	b.Policy.Observer = "observer"
	if wide {
		first, class := b.Snapshot.Pools[0], b.Policy.Classes[0]
		b.Snapshot.Pools, b.Policy.Classes = nil, nil
		b.Policy.MinSamples = 1
		b.Snapshot.UpstreamRPS, r.e.Demand = 42, 42
		b.Snapshot.Scenarios[0].RetryPermille = 0
		for i := range 3 {
			pool := first
			pool.ID, pool.Ingress, pool.Model, pool.Prefix = fmt.Sprintf("chat-%d", i), fmt.Sprintf("gw-%d", i), fmt.Sprintf("model-%d", i), nil
			b.Snapshot.Graph[pool.ID] = []string{"tp-b"}
			b.Snapshot.Pools = append(b.Snapshot.Pools, pool)
			g := replicaOf(r.fleet.region[first.Ingress])
			g.DB, g.Audience, g.Routes = &testutil.Memory{}, pool.Ingress, map[string]gateway.Route{}
			for j := range 14 {
				c := class
				c.Name, c.Models, c.Input, c.Output, c.Demand, c.RetryPermille = fmt.Sprintf("chat-%02d", i*14+j), []string{pool.Model}, 1, 1, 1, 0
				b.Policy.Classes = append(b.Policy.Classes, c)
				g.Routes[pool.Ingress+"/"+pool.ID+"/"+c.Name] = gateway.Route{Scope: b.Scope, Config: pool.Config, MaxRPS: 200, MaxInFlight: 1000}
			}
			r.fleet.region[pool.Ingress] = g
		}
	}
	r.b = b
	for _, pool := range b.Snapshot.Pools {
		b.Policy.Regional[pool.Ingress] = "executor"
		g := r.fleet.region[pool.Ingress]
		if backend != nil {
			g.DB = backend(pool.Ingress)
		}
		g.RequireLease = true
		for k, v := range g.Routes {
			v.RequireProof = true
			g.Routes[k] = v
		}
	}
	if _, err := Publish(t.Context(), r.DB, b); err != nil {
		t.Fatal(err)
	}
	r.enroll(t)
	r.e = testutil.Bind(b, r.e)
	r.e.AtomicShards = true
	r.ValidateTargets = func(*store.Tx, string, map[string]map[string]int64, int64) error { return nil }
	if err := store.Update(t.Context(), r.DB, func(tx *store.Tx) error {
		tx.Put("routing/policy/team/chat-prod/", map[string]int{"Version": 1})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	p := r.propose(t, "atomic")
	r.attest(t, p)
	return r, p
}

type missedLease struct{ *fleet }

func (m missedLease) Renew(ctx context.Context, l authority.Lease) (authority.Receipt, error) {
	receipt, err := m.fleet.Renew(ctx, l)
	if l.Ingress == "gw-c" {
		return authority.Receipt{}, errors.New("ack lost after lease persisted")
	}
	return receipt, err
}
func atomicPermit(t *testing.T, r *rig, p Plan) *authority.Permit {
	t.Helper()
	var v *authority.Permit
	err := store.Update(t.Context(), r.DB, func(tx *store.Tx) error {
		var err error
		v, err = ReadAtomicPermit(tx, p, r.now.Unix())
		return err
	})
	if err != nil || v == nil {
		t.Fatal("no committed permit", err)
	}
	return v
}
func assertAtomicStart(t *testing.T, r *rig, p Plan, permit *authority.Permit, want bool) {
	t.Helper()
	for _, c := range p.Commands {
		l := c.Limits[0]
		g := r.fleet.region[l.Ingress]
		e := gateway.Event{Pool: l.Pool, Class: l.Class, Plan: c.Plan, RequestID: model.NewID(), Action: "START", Permit: permit}
		err := g.Handle(t.Context(), e)
		if (err == nil) != want {
			t.Fatal("unexpected activation", l.Ingress, want, err)
		}
		if want {
			e.Action = "FINISH"
			e.Permit = nil
			if err = g.Handle(t.Context(), e); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestAtomicAllOrNone(t *testing.T) {
	r, p := atomicSetup(t, nil)
	for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, a)
	}
	r.d.Endpoint = missedLease{r.fleet}
	ctx := t.Context()
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	if h := r.load(t, "atomic"); h.State != "HOLD" || !h.Reserved || r.budget(t) == 0 {
		t.Fatal("lost ack released budget")
	}
	for _, prefix := range []string{"atomic-live/", "activation/"} {
		row, err := r.DB.Get(ctx, prefix+p.key())
		if err != nil || row.Revision != 0 {
			t.Fatal("partial release", prefix, err)
		}
	}
	assertAtomicStart(t, r, p, nil, false)
}
func TestAtomicLifecycle(t *testing.T) {
	var backend func(string) store.Backend
	if bin := os.Getenv("ETCD_BIN"); bin != "" {
		backend = testutil.LocalEtcd(t, bin)
	}
	exerciseAtomicLifecycle(t, backend)
}
func TestAtomicIsolatedRegions(t *testing.T) {
	bin := os.Getenv("ETCD_BIN")
	if bin == "" {
		t.Skip("ETCD_BIN required for separate regional databases")
	}
	exerciseAtomicLifecycle(t, func(role string) store.Backend { return testutil.LocalEtcd(t, bin)(role) })
}
func exerciseAtomicLifecycle(t *testing.T, backend func(string) store.Backend) {
	r, p := atomicSetup(t, backend)
	ctx := t.Context()
	for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, a)
	}
	grants, err := r.d.authorize(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range grants {
		if _, err := r.fleet.Install(ctx, g); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.d.commitGroup(ctx, p, grants); err != nil {
		t.Fatal(err)
	}
	if _, err := r.d.renew(ctx, p, grants, r.now.Unix()+authority.LeaseSec); err != nil {
		t.Fatal(err)
	}
	assertAtomicStart(t, r, p, nil, false)
	// Simulate a worker disappearing after every regional write but before publication.
	recovered := Dispatcher{Service: r.Service, Key: r.d.Key, Endpoint: r.fleet}
	if err = recovered.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	p = r.load(t, "atomic")
	if p.State != "VERIFYING" {
		t.Fatal(p.State)
	}
	view, err := r.Execution(ctx, user("auditor"), p.ID)
	if err != nil || view.PermitUntil <= r.now.Unix() || view.AtomicDigest != p.Decision.AtomicDigest {
		t.Fatal(view, err)
	}
	permit := atomicPermit(t, r, p)
	assertAtomicStart(t, r, p, nil, false)
	bad := *permit
	bad.Until++
	assertAtomicStart(t, r, p, &bad, false)
	assertAtomicStart(t, r, p, permit, true)
	r.attest(t, p)
	edge := user("executor")
	edge.Subject = "front"
	if v, err := r.Upstream(ctx, edge, "gw-b"); err != nil || v.Group != permit.Group || v.Until > permit.Until {
		t.Fatal(v, err)
	}
	r.now = r.now.Add(time.Second)
	r.attest(t, p)
	if err := recovered.Monitor(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	newer := atomicPermit(t, r, p)
	if newer.Until <= permit.Until {
		t.Fatal("no renewal")
	}
	r.now = r.now.Add(time.Second)
	recovered.Endpoint = missedLease{r.fleet}
	if err := recovered.Monitor(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	held := r.load(t, "atomic")
	if held.State != "HOLD" || r.budget(t) == 0 {
		t.Fatal("not held")
	}
	if _, err := r.Upstream(ctx, edge, "gw-b"); err == nil {
		t.Fatal("still projecting")
	}
	r.now = time.Unix(newer.Until, 0)
	assertAtomicStart(t, r, p, newer, false)
	p = r.advance(t, held, "COMPENSATE")
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	if r.budget(t) == 0 {
		t.Fatal("released before independent drain proof")
	}
	r.now = r.now.Add(2 * time.Second)
	for i, c := range p.Commands {
		proof := gateway.DrainProof{Route: c.Limits[0].Route(), Plan: c.Plan, GrantID: c.ID, Watermark: r.now.Unix(), SourceDigest: model.Hash(c)}
		if err := r.fleet.region[c.Audience].Reconcile(ctx, proof); err != nil {
			t.Fatal(err)
		}
		if err := r.d.Deliver(ctx, p.key()); err != nil {
			t.Fatal(err)
		}
		if i == 0 && r.budget(t) == 0 {
			t.Fatal("partial drain released group")
		}
	}
	if r.budget(t) != 0 || r.load(t, "atomic").State != "REVOKED" {
		t.Fatal("group not released")
	}
}

type unpersistedLease struct{ *fleet }

func (m unpersistedLease) Renew(ctx context.Context, l authority.Lease) (authority.Receipt, error) {
	if l.Ingress != "gw-c" {
		return m.fleet.Renew(ctx, l)
	}
	row, err := m.Read(ctx, model.Limit{Ingress: "gw-c", Pool: "chat-c", Class: "chat"})
	row.Group, row.LeaseUntil = l.Group, l.Until
	return row, err
}
func TestAtomicRenewNeedsReadback(t *testing.T) {
	r, p := atomicSetup(t, nil)
	for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, a)
	}
	r.d.Endpoint = unpersistedLease{r.fleet}
	if err := r.d.Deliver(t.Context(), p.key()); err != nil {
		t.Fatal(err)
	}
	if h := r.load(t, "atomic"); h.State != "HOLD" || !h.Reserved {
		t.Fatal("published without a durable lease", h.State)
	}
}

func TestAtomicWideGroup(t *testing.T) {
	var backend func(string) store.Backend
	if bin := os.Getenv("ETCD_BIN"); bin != "" {
		backend = testutil.LocalEtcd(t, bin)
	}
	r, p := atomicGroup(t, backend, true)
	limits := p.Decision.Steps[0].Limits
	if _, fits := p.Policy.Cells(limits, len(p.Charges), p.SourceCount); fits || len(limits) != 42 {
		t.Fatal("expected a multi-cell plan", len(limits))
	}
	for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, a)
	}
	if err := r.d.Deliver(t.Context(), p.key()); err != nil {
		t.Fatal(err)
	}
	p = r.load(t, "atomic")
	if p.State != "VERIFYING" || len(p.Commands) != 42 {
		t.Fatal(p.State, len(p.Commands))
	}
	assertAtomicStart(t, r, p, atomicPermit(t, r, p), true)
}

func TestAtomicContendedReservation(t *testing.T) {
	var backend func(string) store.Backend
	if bin := os.Getenv("ETCD_BIN"); bin != "" {
		backend = testutil.LocalEtcd(t, bin)
	}
	r, a := atomicSetup(t, backend)
	b := r.propose(t, "competitor")
	r.attest(t, b)
	a, b = r.advance(t, a, "APPROVE"), r.advance(t, b, "APPROVE")
	ctx := t.Context()
	result := make(chan error, 2)
	start := make(chan struct{})
	for _, p := range []Plan{a, b} {
		go func() {
			<-start
			_, err := r.Transition(ctx, user("executor"), p.ID, p.Version, transition(p, "RESERVE"))
			result <- err
		}()
	}
	close(start)
	x, y := <-result, <-result
	if (x == nil) == (y == nil) {
		t.Fatal("expected one winner", x, y)
	}
	winner, loser := r.load(t, "atomic"), r.load(t, "competitor")
	if loser.Reserved {
		winner, loser = loser, winner
	}
	if winner.State != "RESERVED" || !winner.QuotaTracked || loser.Reserved || loser.QuotaTracked || len(loser.Commands) != 0 || loser.State != "APPROVED" {
		t.Fatal("split reservation")
	}
	for _, c := range winner.Commands {
		id, err := r.Follow(ctx, winner.Domain, c.Audience)
		if err != nil || id != winner.ID {
			t.Fatal("mixed ownership", id, err)
		}
		f, err := store.Get[fence](ctx, r.DB, "fences/"+c.Limits[0].Route())
		if err != nil || f.Owner != winner.key() {
			t.Fatal("incorrect route fence", f, err)
		}
	}
	balances, err := r.budgets(ctx, r.b)
	if err != nil {
		t.Fatal(err)
	}
	for k, n := range winner.Charges {
		if balances[k].Used != n {
			t.Fatal("double charge", k)
		}
	}
}

func TestAtomicStaleShare(t *testing.T) {
	r, p := atomicSetup(t, nil)
	p = r.advance(t, p, "APPROVE")
	ctx := t.Context()
	if err := store.Update(ctx, r.DB, func(tx *store.Tx) error {
		tx.Put("ledger/backbone", planner.Budget{Partition: model.Hash("another-owner"), Share: p.Ceilings["backbone"]})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_, err := r.Transition(ctx, user("executor"), p.ID, p.Version, transition(p, "RESERVE"))
	if err == nil || r.budget(t) != 0 || r.load(t, "atomic").Reserved {
		t.Fatal("stale partition was charged", err)
	}
}

func TestAtomicProofAndIntentDrift(t *testing.T) {
	for _, stage := range []string{"proof", "intent"} {
		t.Run(stage, func(t *testing.T) {
			r, p := atomicSetup(t, nil)
			ctx := t.Context()
			for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
				p = r.advance(t, p, a)
			}
			if err := store.Update(ctx, r.DB, func(tx *store.Tx) error {
				if stage == "proof" {
					tx.Delete("proof/" + p.Domain + p.Decision.Proof)
				} else {
					tx.Put(p.intentsKey(), p.Commands[:1])
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := r.d.Deliver(ctx, p.key()); err != nil {
				t.Fatal(err)
			}
			held := r.load(t, "atomic")
			if held.State != "HOLD" || !held.Reserved {
				t.Fatal("drift accepted", held.State)
			}
			for _, c := range p.Commands {
				row, err := r.DB.Get(ctx, "signed/"+c.ID)
				if err != nil || row.Revision != 0 {
					t.Fatal("partial issuance", err)
				}
			}
		})
	}
}

func TestAtomicShareChangeFreezesActiveGroup(t *testing.T) {
	r, p := atomicSetup(t, nil)
	ctx := t.Context()
	for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, a)
	}
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	p = r.load(t, "atomic")
	r.attest(t, p)
	if err := store.Update(ctx, r.DB, func(tx *store.Tx) error {
		var curr planner.Budget
		if err := tx.Read("ledger/backbone", &curr); err != nil {
			return err
		}
		curr.Partition, curr.Share = model.Hash("reassigned"), curr.Ceiling
		tx.Put("ledger/backbone", curr)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.d.Monitor(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	if held := r.load(t, "atomic"); held.State != "HOLD" || r.budget(t) != p.Charges["backbone"] {
		t.Fatal("not held", held.State)
	}
	if row, err := r.DB.Get(ctx, "atomic-live/"+p.key()); err != nil || row.Revision != 0 {
		t.Fatal("permit still live", err)
	}
}
