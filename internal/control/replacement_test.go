package control

import (
	"infershift/internal/model"
	"infershift/internal/store"
	"testing"
)

func TestReplacementRetainsDebt(t *testing.T) {
	r := setup(t)
	p := r.apply(t)
	ctx := t.Context()
	r.e.Replaces = p.ID
	r.e.RequestID = "substitute"
	if _, err := r.Evaluate(ctx, user("sre"), r.e); err == nil {
		t.Fatal("replaced an active plan")
	}
	p = r.advance(t, p, "HOLD")
	used := r.budget(t)
	if _, err := r.Evaluate(ctx, user("sre"), r.e); err != nil {
		t.Fatal(err)
	}
	id, err := store.Get[string](ctx, r.DB, "decisions/"+p.Domain+r.e.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Compute(ctx, p.Domain+id); err != nil {
		t.Fatal(err)
	}
	next := r.load(t, r.e.RequestID)
	proof, err := r.Evidence(ctx, user("sre"), next.Decision.Proof)
	if err != nil || proof.Previous == nil || proof.Previous.Digest != model.Hash(p.Decision) || proof.Previous.Held["backbone"] != used || r.budget(t) != used || next.Reserved || next.Approver != "" {
		t.Fatal("lost obligations", err)
	}
}
