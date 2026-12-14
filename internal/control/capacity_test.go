package control

import (
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
	"testing"
)

func TestCapacityAfterTransfer(t *testing.T) {
	r := setup(t)
	ctx := t.Context()
	p := r.advance(t, r.propose(t, "share"), "APPROVE")
	if err := store.Update(ctx, r.DB, func(tx *store.Tx) error {
		tx.Put("ledger/backbone", planner.Budget{Partition: model.Hash("shared"), Share: 0})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Transition(ctx, user("executor"), p.ID, p.Version, transition(p, "RESERVE")); err == nil {
		t.Fatal("stale capacity granted")
	}
	if err := store.Update(ctx, r.DB, func(tx *store.Tx) error {
		tx.Put("ledger/backbone", planner.Budget{Used: 2000000000, Ceiling: 2000000000})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	v, err := r.Capacity(ctx, user("sre"))
	if err != nil {
		t.Fatal(err)
	}
	row := v.Resources["backbone"]
	if row.Free != 0 || row.Deficit <= 0 || row.Used != 2000000000 {
		t.Fatal(row)
	}
}
