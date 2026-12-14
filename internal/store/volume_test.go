package store_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"testing"

	client "go.etcd.io/etcd/client/v3"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestLargeAtomicStore(t *testing.T) {
	bin := os.Getenv("ETCD_BIN")
	if bin == "" {
		t.Skip("requires ETCD_BIN")
	}
	db := testutil.LocalEtcd(t, bin)("volume").(store.Etcd)
	ctx := context.Background()
	raw := make([]byte, 2100000)
	rand.Read(raw)
	big := hex.EncodeToString(raw)
	keys := make([]string, 8002)
	writes := map[string][]byte{"plans/big": []byte(big)}
	for i := range keys {
		keys[i] = fmt.Sprintf("ledger/r%d", i)
		writes[keys[i]] = []byte("5")
	}
	if ok, err := db.Commit(ctx, nil, writes); !ok || err != nil {
		t.Fatal("atomic write", err)
	}
	got, err := db.Get(ctx, "plans/big")
	if err != nil || string(got.Value) != big {
		t.Fatal("blob", err)
	}
	rows, err := db.Batch(ctx, keys)
	if err != nil || len(rows) != len(keys) {
		t.Fatal("pages", err)
	}
	for _, v := range rows {
		if v.Revision != got.Revision || string(v.Value) != "5" {
			t.Fatal("split revision")
		}
	}
	if ok, err := db.Commit(ctx, nil, map[string][]byte{keys[0]: []byte("6")}); err != nil || !ok {
		t.Fatal(err)
	}
	if ok, err := db.Commit(ctx, map[string]int64{keys[0]: got.Revision}, map[string][]byte{"activation/partial": []byte("true")}); ok || err != nil {
		t.Fatal("stale commit", err)
	}
	if row, err := db.Get(ctx, "activation/partial"); err != nil || row.Revision != 0 {
		t.Fatal("escaped failed CAS", err)
	}

	blobs, err := db.Client.Get(ctx, db.Prefix+"@blob/", client.WithPrefix(), client.WithKeysOnly())
	if err != nil || len(blobs.Kvs) < 2 {
		t.Fatal("no staged blocks", err)
	}
	block := string(blobs.Kvs[1].Key)
	if _, err = db.Client.Put(ctx, block, "bad"); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Get(ctx, "plans/big"); err == nil {
		t.Fatal("corrupt chunk accepted")
	}
	if ok, err := db.Commit(ctx, nil, map[string][]byte{"activation/bad": writes["plans/big"]}); ok || err == nil {
		t.Fatal("reused corrupt block")
	}
	if _, err = db.Client.Delete(ctx, block); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Get(ctx, "plans/big"); err == nil {
		t.Fatal("missing chunk accepted")
	}
	if ok, err := db.Commit(ctx, map[string]int64{"plans/big": 0}, map[string][]byte{"activation/partial": writes["plans/big"]}); ok || err != nil {
		t.Fatal("lost publication CAS", err)
	}
	if x, err := db.Get(ctx, "activation/partial"); err != nil || x.Revision != 0 {
		t.Fatal("staged chunk visible after failed CAS")
	}
	pages, err := db.Client.Get(ctx, db.Prefix+"@page/", client.WithPrefix(), client.WithKeysOnly())
	if err != nil || len(pages.Kvs) == 0 {
		t.Fatal(err)
	}
	if _, err = db.Client.Delete(ctx, string(pages.Kvs[0].Key)); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Batch(ctx, keys); err == nil {
		t.Fatal("lost page treated as unclaimed budget")
	}
}

func TestGroupedReadFences(t *testing.T) {
	bin := os.Getenv("ETCD_BIN")
	if bin == "" {
		t.Skip("requires ETCD_BIN")
	}
	db := testutil.LocalEtcd(t, bin)("guards").(store.Etcd)
	ctx := t.Context()
	keys := []string{}
	for i := 0; i < 2000; i++ {
		keys = append(keys, fmt.Sprintf("binding/t/s/p-%d", i))
	}
	key := keys[len(keys)-1]
	mutate := func(refresh, remove bool) error {
		return store.Update(ctx, db, func(tx *store.Tx) error {
			var v int
			if err := tx.Read(key, &v); err != nil && !errors.Is(err, store.Missing) {
				return err
			}
			if remove {
				tx.Delete(key)
			} else {
				tx.Put(key, v+1)
			}
			if refresh {
				tx.KeepEligibility(key)
			}
			return nil
		})
	}
	for _, tc := range []struct {
		eligibility, refresh, remove bool
		attempts                     int
	}{{true, true, false, 1}, {false, true, false, 2}, {true, false, false, 2}, {true, false, true, 2}} {
		if err := mutate(false, false); err != nil {
			t.Fatal(err)
		}
		attempts := 0
		err := store.Update(ctx, db, func(tx *store.Tx) error {
			prefetch := tx.Prefetch
			if tc.eligibility {
				prefetch = tx.PrefetchEligibility
			}
			if err := prefetch(keys); err != nil {
				return err
			}
			attempts++
			if attempts == 1 {
				tx.BeforeCommit(func(*store.Tx) error { return mutate(tc.refresh, tc.remove) })
			}
			tx.Put("verified", true)
			return nil
		})
		if err != nil || attempts != tc.attempts {
			t.Fatal(tc, attempts, err)
		}
	}
	old := "managed/t/s/gw/0"
	if _, err := db.Client.Put(ctx, db.Prefix+old, `"legacy"`); err != nil {
		t.Fatal(err)
	}
	if got, err := store.Get[string](ctx, db, old); err != nil || got != "legacy" {
		t.Fatal(got, err)
	}
	if err := store.Update(ctx, db, func(tx *store.Tx) error { tx.Put(old, "new"); return nil }); err != nil {
		t.Fatal(err)
	}
	if err := store.Update(ctx, db, func(tx *store.Tx) error { tx.Delete(old); return nil }); err != nil {
		t.Fatal(err)
	}
	if x, err := db.Scan(ctx, "managed/t/s/gw/", "", 1); err != nil || len(x) != 0 {
		t.Fatal("legacy resurrection", x, err)
	}
}
