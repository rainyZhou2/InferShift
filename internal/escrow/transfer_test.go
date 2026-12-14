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

func TestIrrevocableDebitAndExactlyOnceCredit(t *testing.T) {
	ctx := t.Context()
	a, b := &testutil.Memory{}, &testutil.Memory{}
	ka, sk, _ := ed25519.GenerateKey(rand.Reader)
	kb, _, _ := ed25519.GenerateKey(rand.Reader)
	m := Manifest{Resource: "wan", Epoch: 1, Total: 100, Members: map[string]Member{"a": {60, ka}, "b": {40, kb}}}
	for id, db := range map[string]store.Backend{"a": a, "b": b} {
		if err := Initialize(ctx, db, id, m); err != nil {
			t.Fatal(err)
		}
	}
	key := "ledger/wan"
	v, _ := store.Get[planner.Budget](ctx, a, key)
	v.Used = 21
	write := func() {
		if err := store.Update(ctx, a, func(tx *store.Tx) error { tx.Put(key, v); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	write()
	x := Move{ID: "move", Resource: "wan", Partition: model.Hash(m), From: "a", To: "b", Units: 40}
	if _, err := Export(ctx, a, "a", x, sk); err == nil {
		t.Fatal("spent active capacity")
	}
	v.Used = 20
	write()
	for range 2 {
		proof, err := Export(ctx, a, "a", x, sk)
		if err != nil {
			t.Fatal(err)
		}
		forged := proof
		forged.Move.Units++
		if err := Import(ctx, b, "b", forged); err == nil {
			t.Fatal("accepted forgery")
		}
		if err := Import(ctx, b, "b", proof); err != nil {
			t.Fatal(err)
		}
	}
	if err := Initialize(ctx, a, "a", m); err != nil {
		t.Fatal(err)
	}
	left, _ := store.Get[planner.Budget](ctx, a, key)
	right, _ := store.Get[planner.Budget](ctx, b, key)
	if left.Share != 20 || right.Share != 80 || left.Used != 20 {
		t.Fatal(left, right)
	}
}
