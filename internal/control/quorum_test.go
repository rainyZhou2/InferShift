package control

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	client "go.etcd.io/etcd/client/v3"

	"infershift/internal/authority"
	"infershift/internal/gateway"
	"infershift/internal/model"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestGuardedQuorum(t *testing.T) {
	for _, count := range []int{3, 5} {
		t.Run(fmt.Sprintf("%d-members", count), func(t *testing.T) { checkGuardedQuorum(t, count) })
	}
}
func checkGuardedQuorum(t *testing.T, count int) {
	q := testutil.NewSizedQuorum(t, count)
	regions := testutil.LocalEtcd(t, os.Getenv("ETCD_BIN"))
	prepare := func(name string) (*rig, Plan) {
		t.Helper()
		r, p := atomicSetup(t, func(role string) store.Backend {
			if role == "control" {
				return store.Etcd{Client: q.Client, Prefix: "/test/" + name + "/"}
			}
			return regions(name + "/" + role)
		})
		p = r.advance(t, p, "APPROVE")
		p = r.advance(t, p, "RESERVE")
		if !p.Reserved || len(p.Commands) == 0 || r.budget(t) == 0 {
			t.Fatal("expected a durable reservation and fenced intents")
		}
		return r, p
	}
	snapshot := func() *client.GetResponse {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		rows, err := q.Client.Get(ctx, "/test/", client.WithPrefix())
		if err != nil || rows.More || rows.Count == 0 {
			t.Fatal("incomplete control snapshot", err)
		}
		return rows
	}
	unchanged := func(before *client.GetResponse) {
		t.Helper()
		after := snapshot()
		if before.Header.Revision != after.Header.Revision || !reflect.DeepEqual(before.Kvs, after.Kvs) {
			t.Fatalf("control state drifted, records %d -> %d, revision %d -> %d",
				before.Count, after.Count, before.Header.Revision, after.Header.Revision)
		}
		t.Logf("reconciled %d control records at revision %d", after.Count, after.Header.Revision)
	}
	deliver := func(r *rig, p Plan) Plan {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		d := r.d
		if count == 5 {
			d, _ = separated(r)
		}
		if err := d.Deliver(ctx, p.key()); err != nil {
			t.Fatal(err)
		}
		applied := r.load(t, "atomic")
		if applied.State != "VERIFYING" || !applied.Reserved || applied.Version != p.Version+1 {
			t.Fatal("failed to publish the full command set", applied.State)
		}
		return applied
	}

	active, first := prepare("active")
	before := snapshot()
	// A five-member deployment must continue issuing after two losses.
	crashed := q.CrashLeader(t)
	unchanged(before)
	if count == 5 {
		q.CrashLeader(t)
		unchanged(before)
	}
	first = active.advance(t, first, "APPLY")
	first = deliver(active, first)
	permit := atomicPermit(t, active, first)
	elapsed := time.Since(crashed)
	if elapsed > time.Minute {
		t.Fatal("Guarded recovery exceeded 60 seconds", elapsed)
	}
	t.Logf("post-election APPLY, issuance, gateway readback and permit recovered in %s", elapsed)

	// The second deployment has committed APPLY but no grants yet. Its gateways
	// use a store that remains available throughout the management outage.
	pending, second := prepare("pending")
	second = pending.advance(t, second, "APPLY")
	before = snapshot()
	q.CrashLeader(t)
	for _, attempt := range []func(context.Context) error{
		func(ctx context.Context) error {
			grants, err := pending.d.authorize(ctx, second)
			if len(grants) != 0 {
				t.Fatal("signatures escaped without a committed issuance")
			}
			return err
		},
		func(ctx context.Context) error { return pending.d.Deliver(ctx, second.key()) },
	} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err := attempt(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, rpctypes.ErrNoLeader) {
			t.Fatal("expected quorum loss to prevent issuance and dispatch", err)
		}
	}
	active.now = active.now.Add(time.Second)
	assertAtomicStart(t, active, first, permit, true)
	assertExpiredPermit(t, active, first, permit)
	q.Restore(t)
	unchanged(before)
	if _, err := pending.d.loadGrants(t.Context(), second); !errors.Is(err, store.Missing) {
		t.Fatal("unconfirmed signature became visible after recovery", err)
	}
	for _, cmd := range second.Commands {
		if _, err := pending.fleet.Read(t.Context(), cmd.Limits[0]); !errors.Is(err, store.Missing) {
			t.Fatal("unexpected installation before reconciliation", cmd.Audience, err)
		}
	}
	second = deliver(pending, second)
	assertAtomicStart(t, pending, second, atomicPermit(t, pending, second), true)
}

func assertExpiredPermit(t *testing.T, r *rig, p Plan, permit *authority.Permit) {
	t.Helper()
	r.now = time.Unix(permit.Until, 0)
	for _, cmd := range p.Commands {
		l := cmd.Limits[0]
		err := r.fleet.region[cmd.Audience].Handle(t.Context(), gateway.Event{
			Pool: l.Pool, Class: l.Class, Plan: cmd.Plan, Action: "START", RequestID: model.NewID(), Permit: permit,
		})
		var fault *model.Fault
		if !errors.As(err, &fault) || fault.Code != "inactive-grant" {
			t.Fatal("expected the local lease to close at expiry", cmd.Audience, err)
		}
	}
}
