package escrow

import (
	"crypto/ed25519"
	"crypto/rand"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"testing"
)

func TestBatchIsIndivisible(t *testing.T) {
	a, b := &testutil.Memory{}, &testutil.Memory{}
	ctx := t.Context()
	pub, sk, _ := ed25519.GenerateKey(rand.Reader)
	pk, _, _ := ed25519.GenerateKey(rand.Reader)
	var moves []Move
	for _, k := range []string{"mem", "wan"} {
		m := Manifest{k, 1, 100, map[string]Member{"a": {60, pub}, "b": {40, pk}}}
		if err := Initialize(ctx, a, "a", m); err != nil {
			t.Fatal(err)
		}
		if err := Initialize(ctx, b, "b", m); err != nil {
			t.Fatal(err)
		}
		moves = append(moves, Move{"multi", k, model.Hash(m), "a", "b", 20})
	}
	moves[1].Units = 61
	if _, err := ExportBatch(ctx, a, "a", moves, sk); err == nil {
		t.Fatal("overspend")
	}
	moves[1].Units = 20
	for range 2 {
		proof, err := ExportBatch(ctx, a, "a", moves, sk)
		if err != nil {
			t.Fatal(err)
		}
		if err := Import(ctx, b, "b", Transfer{Move: moves[0], Signature: proof.Signature}); err == nil {
			t.Fatal("partial credit")
		}
		if err := ImportBatch(ctx, b, "b", proof); err != nil {
			t.Fatal(err)
		}
	}
	for k, want := range map[*testutil.Memory]int64{a: 40, b: 60} {
		for _, m := range moves {
			share, err := store.Get[planner.Budget](ctx, k, "ledger/"+m.Resource)
			if err != nil || share.Share != want {
				t.Fatal(share, err)
			}
		}
	}
}
