package fleet

import (
	"context"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"testing"
	"time"
)

type heartbeatDB struct {
	testutil.Memory
	batches, reads int
	failure        error
}

func (db *heartbeatDB) Get(ctx context.Context, key string) (store.Entry, error) {
	db.reads++
	return db.Memory.Get(ctx, key)
}
func (db *heartbeatDB) Batch(ctx context.Context, keys []string) (map[string]store.Entry, error) {
	db.batches++
	out := make(map[string]store.Entry)
	for _, k := range keys {
		out[k], _ = db.Memory.Get(ctx, k)
	}
	return out, db.failure
}

func TestReportBatchesIndependentReads(t *testing.T) {
	db := new(heartbeatDB)
	s := Service{DB: db, Now: func() time.Time { return time.Unix(1000, 0) }}
	ctx := t.Context()
	_, err := s.Command(ctx, admin, register())
	check(t, err, "")
	r := Report{"beat", "east", 1, Sample{At: 1000, GPUs: 8, Healthy: true, Peers: []string{}}}
	db.reads, db.batches = 0, 0
	_, err = s.Report(ctx, reporter, r)
	check(t, err, "")
	if db.batches != 1 || db.reads != 0 {
		t.Fatalf("heartbeat had %d batched, %d individual reads", db.batches, db.reads)
	}
	db.failure = context.DeadlineExceeded
	if _, err = s.Report(ctx, reporter, r); err != db.failure {
		t.Fatalf("unconfirmed read lost: %v", err)
	}
	db.failure = nil
	_, err = s.Report(ctx, reporter, r)
	check(t, err, "")
	r.Sample.GPUs = 1
	_, err = s.Report(ctx, reporter, r)
	check(t, err, "idempotency-conflict")
}
