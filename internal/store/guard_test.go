package store_test

import (
	"errors"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"testing"
)

func TestGuardFencesEveryWrite(t *testing.T) {
	db := &testutil.Memory{}
	denied := errors.New("revoked")
	ctx := store.Guarded(t.Context(), func(tx *store.Tx) error { return denied })
	if err := store.Update(ctx, db, func(tx *store.Tx) error { tx.Put("resource", 1); return nil }); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	if _, err := store.Get[int](ctx, db, "resource"); !errors.Is(err, store.Missing) {
		t.Fatal(err)
	}
}
