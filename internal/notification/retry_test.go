package notification

import (
	"crypto/tls"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"testing"
	"time"
)

func TestDeadLetterPreservesOrderAndCanBeRequeued(t *testing.T) {
	ctx := t.Context()
	db := &testutil.Memory{}
	n := time.Unix(1000, 0)
	r := New(db, func() time.Time { return n }, "", &tls.Config{})
	a := control.Identity{Tenant: "team", Scope: "app", Role: "operator", Subject: "owner"}
	if err := store.Update(ctx, db, func(tx *store.Tx) error {
		return Enqueue(tx, "team/app/", "east", fleet.Alarm{ID: "event", Kind: "TTFT"})
	}); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if err := r.Deliver(ctx, "event"); err == nil {
			t.Fatal("unexpected success")
		}
		n = n.Add(time.Hour)
	}
	if err := store.Update(ctx, db, func(tx *store.Tx) error {
		return Enqueue(tx, "team/app/", "east", fleet.Alarm{ID: "event", Kind: "TTFT", Resolved: n.Unix()})
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := r.status(ctx, "team/app/", nil)
	if err != nil || len(rows.Failed) != 1 {
		t.Fatal(rows, err)
	}
	if _, err := store.Get[int64](ctx, db, "notify/event"); err != store.Missing {
		t.Fatal(err)
	}
	cmd := command{RequestID: "again", Action: "RETRY", ID: rows.Failed[0].Event.ID}
	for range 2 {
		if err := r.change(ctx, a, cmd); err != nil {
			t.Fatal(err)
		}
	}
	q, err := store.Get[pending](ctx, db, "outbox/event")
	if err != nil || q.Blocked || len(q.Events) != 2 || q.Events[0].Phase != "opened" || q.Events[1].Phase != "resolved" {
		t.Fatal(q, err)
	}
}
