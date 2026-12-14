package notification

import (
	"context"
	"fmt"
	"infershift/internal/fleet"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"testing"
)

type regressioncount struct {
	store.Backend
	reads int
}

func (c *regressioncount) Get(ctx context.Context, key string) (store.Entry, error) {
	c.reads++
	return c.Backend.Get(ctx, key)
}
func TestResumableReindexIsolatesDamagedRows(t *testing.T) {
	ctx := t.Context()
	db := &regressioncount{Backend: &testutil.Memory{}}
	relay := Relay{db: db}
	for i := 0; i < 128; i++ {
		key := fmt.Sprintf("a%03d", i)
		if err := store.Update(ctx, db, func(tx *store.Tx) error {
			return Enqueue(tx, "team/app/", "east", fleet.Alarm{ID: key, Kind: "OFFLINE", Opened: 1000})
		}); err != nil {
			t.Fatal(err)
		}
	}
	db.reads = 0
	for range 3 {
		if err := relay.Reindex(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if db.reads >= 160 {
		t.Errorf("reread indexed rows after restart: %d reads", db.reads)
	}
	if err := store.Update(ctx, db, func(tx *store.Tx) error {
		tx.Put("outbox/z", pending{Blocked: true, Events: []Event{{ID: "z-opened", Domain: "team/app/", Alarm: fleet.Alarm{ID: "z", Opened: 1000}}}})
		tx.Put("outbox/zz", pending{Events: []Event{{ID: "zz-opened", Domain: "team/app/", Alarm: fleet.Alarm{ID: "zz", Opened: 1000}}}})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		err := relay.Reindex(ctx)
		if err != nil {
			t.Fatal(err)
		}
	}
	row, err := store.Get[pending](ctx, db, "outbox/zz")
	if err != nil || !row.Indexed {
		t.Fatal("healthy row not indexed", err)
	}
	if _, err := store.Get[pending](ctx, db, "outbox/z"); err != nil {
		t.Fatal(err)
	}
	if err := store.Update(ctx, db, func(tx *store.Tx) error {
		e := Event{ID: "z-opened", Domain: "team/app/", Alarm: fleet.Alarm{ID: "z", Opened: 1000}}
		tx.Put("undelivered/team/app/"+retryID(e), failedEvent{At: 1001, Event: e})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := relay.Reindex(ctx); err != nil {
		t.Fatal(err)
	}
	row, err = store.Get[pending](ctx, db, "outbox/z")
	if err != nil || !row.Blocked || !row.Indexed || row.FailedAt != 1001 {
		t.Fatal("repaired receipt not recovered", row, err)
	}
}
