package control

import (
	"context"
	"fmt"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"testing"
	"time"
)

func TestQueueIndexOrdersAndSeparatesJobs(t *testing.T) {
	db := &testutil.Memory{}
	s := Service{DB: db, Now: func() time.Time { return time.Unix(30, 0) }}
	ctx := t.Context()
	if err := store.Update(ctx, db, func(tx *store.Tx) error {
		for i := range 100 {
			tx.Put(fmt.Sprintf("plan/%03d", i), int64(i+1))
		}
		tx.Put("plan/broken", "not-due")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	idx := newIndex("plan", &queueSample{})
	defer idx.close()
	if err := idx.refresh(ctx, &s); err != nil {
		t.Fatal(err)
	}
	a, _ := s.partition(ctx, "plan", "a")
	keys := idx.ready(a, 30)
	if len(keys) != 30 || keys[0] != "plan/000" || keys[29] != "plan/029" {
		t.Fatal(keys)
	}
	b, _ := s.partition(ctx, "plan", "b")
	a, _ = s.partition(ctx, "plan", "a")
	seen := map[string]bool{}
	for _, member := range []func(string) bool{a, b} {
		for _, k := range idx.ready(member, 30) {
			if seen[k] {
				t.Fatal(k)
			}
			seen[k] = true
		}
	}
	if len(seen) != 30 {
		t.Fatal(seen)
	}
}
func TestStopClaimsExpireBeforeGrantLease(t *testing.T) {
	r := setup(t)
	ctx := t.Context()
	for _, q := range []string{"watch", "stop"} {
		key := q + "/first"
		if err := store.Update(ctx, r.DB, func(tx *store.Tx) error { tx.Put(key, true); return nil }); err != nil {
			t.Fatal(err)
		}
		if err := r.work(ctx, key, func(ctx context.Context, id string) error {
			lock, err := store.Get[claim](ctx, r.DB, "claims/"+key)
			if err != nil || lock.Until-r.Now().Unix() > 4 {
				t.Fatal(lock, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWatchClaimCoversSubsecondDeadline(t *testing.T) {
	r := setup(t)
	r.now = r.now.Truncate(time.Second).Add(900 * time.Millisecond)
	ctx := t.Context()
	key := "watch/first"
	if err := store.Update(ctx, r.DB, func(tx *store.Tx) error { tx.Put(key, true); return nil }); err != nil {
		t.Fatal(err)
	}
	if err := r.work(ctx, key, func(ctx context.Context, id string) error {
		r.now = r.now.Add(3200 * time.Millisecond)
		called := 0
		run := func(context.Context, string) error { called++; return nil }
		if err := r.work(ctx, key, run); err != nil || called != 0 {
			t.Fatal("premature takeover", called, err)
		}
		r.now = r.now.Add(800 * time.Millisecond)
		if err := r.work(ctx, key, run); err != nil || called != 1 {
			t.Fatal("late takeover", called, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
