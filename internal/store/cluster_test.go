package store_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"

	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestQuorum(t *testing.T) {
	q := testutil.NewQuorum(t)
	db := store.Etcd{Client: q.Client, Prefix: "/test/"}
	increment := func(timeout time.Duration) error {
		ctx, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()
		return store.Update(ctx, db, func(tx *store.Tx) error {
			var n int
			if err := tx.Read("ledger/cell", &n); err != nil && err != store.Missing {
				return err
			}
			tx.Put("ledger/cell", n+1)
			tx.Put(fmt.Sprintf("outbox/%d", n+1), true)
			return nil
		})
	}
	if err := increment(15 * time.Second); err != nil {
		t.Fatal(err)
	}
	permit, stopPermit, err := store.WithPermit(t.Context(), db, time.Now().Add(time.Minute), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer stopPermit()
	usePermit := func(n int) error {
		return store.Update(permit, db, func(tx *store.Tx) error { tx.Put("approved-change", n); return nil })
	}
	if err := usePermit(1); err != nil {
		t.Fatal(err)
	}
	if err := usePermit(2); err != store.Conflict {
		t.Fatal("single-use permit reused", err)
	}
	if n, err := store.Get[int](t.Context(), db, "approved-change"); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if _, err := db.SweepBlobs(t.Context(), ""); err != nil {
		t.Fatal(err)
	}
	failedUpload(t, db, largeBody())
	expirePins(t, db)
	snapshot := func(n int) map[string]store.Entry {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		keys := []string{"approved-change", "ledger/cell"}
		for i := 1; i <= n; i++ {
			keys = append(keys, fmt.Sprintf("outbox/%d", i))
		}
		rows, err := db.Batch(ctx, keys)
		if err != nil || len(rows) != len(keys) || string(rows["ledger/cell"].Value) != fmt.Sprint(n) ||
			rows["ledger/cell"].Revision != rows[keys[len(keys)-1]].Revision {
			t.Fatal("ledger and outbox must commit together", rows, err)
		}
		return rows
	}
	before := snapshot(1)
	start := q.CrashLeader(t)
	if !reflect.DeepEqual(before, snapshot(1)) {
		t.Fatal("lost or modified acknowledged writes during election")
	}
	if err := increment(12 * time.Second); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	if n, err := store.Get[int](ctx, db, "ledger/cell"); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	if keys, err := db.Scan(ctx, "outbox/", "outbox/1", 10); err != nil || len(keys) != 1 || keys[0] != "outbox/2" {
		t.Fatal(keys, err)
	}
	keys := make([]string, 128)
	for i := range keys {
		keys[i] = fmt.Sprint(i)
	}
	entries, err := store.Many[bool](ctx, db, "outbox/", keys)
	if err != nil || !entries["1"] || !entries["2"] || len(entries) != 2 {
		t.Fatal(entries, err)
	}
	if s, err := db.SweepBlobs(ctx, ""); err != nil || s.Removed != 1 || s.Chunks < 2 {
		t.Fatal("quorum collection", s, err)
	}
	before = snapshot(2)
	if elapsed := time.Since(start); elapsed > time.Minute {
		t.Fatal("ledger recovery exceeded 60 seconds", elapsed)
	} else {
		t.Logf("ledger and outbox recovered in %s with unchanged committed revisions", elapsed)
	}
	q.CrashLeader(t)
	pass, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if s, err := db.SweepBlobs(pass, ""); err == nil || s.Removed != 0 {
		t.Fatal("collection without quorum", s, err)
	}
	write, done := context.WithTimeout(t.Context(), 2*time.Second)
	defer done()
	ok, err := db.Commit(write, nil, map[string][]byte{"without-quorum": []byte("true")})
	if ok || !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, rpctypes.ErrNoLeader) {
		t.Fatal("expected a quorum failure on direct write", ok, err)
	}
	q.Restore(t)
	if !reflect.DeepEqual(before, snapshot(2)) {
		t.Fatal("lost or modified acknowledged writes during recovery")
	}
	if row, err := db.Get(t.Context(), "without-quorum"); err != nil || row.Revision != 0 {
		t.Fatal("isolated write became visible after recovery", row, err)
	}
	if err := increment(8 * time.Second); err != nil {
		t.Fatal(err)
	}
	snapshot(3)
}
