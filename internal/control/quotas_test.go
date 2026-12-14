package control

import (
	"infershift/internal/limits"
	"infershift/internal/store"
	"testing"
)

func TestProjectBudgetIsAtomic(t *testing.T) {
	r := setup(t)
	ctx := t.Context()
	p := r.advance(t, r.propose(t, "small"), "APPROVE")
	if err := store.Update(ctx, r.DB, func(tx *store.Tx) error { tx.Put("quota/"+p.Domain, limits.Quota{RPS: 2}); return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Transition(ctx, user("executor"), p.ID, p.Version, transition(p, "RESERVE")); err == nil || err.Error() != "project-quota" {
		t.Fatal(err)
	}
	if r.load(t, "small").Reserved {
		t.Fatal("ledger committed")
	}
}
