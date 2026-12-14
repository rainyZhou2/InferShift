package store_test

import (
	"context"
	"fmt"
	client "go.etcd.io/etcd/client/v3"
	"infershift/internal/store"
	"sync/atomic"
	"testing"
	"time"
)

// Block every page after the first, before it can reach etcd.
type delayedPages struct {
	client.KV
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

func (k *delayedPages) Txn(ctx context.Context) client.Txn {
	if k.calls.Add(1) > 1 {
		k.started <- struct{}{}
		select {
		case <-k.release:
		case <-ctx.Done():
		}
	}
	return k.KV.Txn(ctx)
}

func TestLargeAtomicStorePipelinedRevision(t *testing.T) {
	db := gcDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var keys []string
	for page := range 8 {
		batch := map[string][]byte{}
		for j := range 96 {
			k := fmt.Sprintf("survey/a/b/%d-%d", page, j)
			keys = append(keys, k)
			batch[k] = []byte("1")
		}
		if ok, err := db.Commit(ctx, nil, batch); err != nil || !ok {
			t.Fatal(err)
		}
	}
	hook := &delayedPages{KV: db.Client.KV, started: make(chan struct{}, 8), release: make(chan struct{})}
	db.Client.KV = hook
	defer func() { db.Client.KV = hook.KV }()
	var rows map[string]store.Entry
	var err error
	done := make(chan struct{})
	go func() { defer close(done); rows, err = db.Batch(ctx, keys) }()
	defer func() { cancel(); <-done }()
	for range 2 {
		select {
		case <-hook.started:
		case <-time.After(time.Second):
			t.Fatal("serial page stall")
		}
	}
	if _, err := hook.KV.Delete(ctx, db.Prefix+"survey/", client.WithPrefix()); err != nil {
		t.Fatal(err)
	}
	if hook.calls.Load() > 5 {
		t.Fatal("unbounded read workers")
	}
	close(hook.release)
	<-done
	if err != nil || len(rows) != len(keys) {
		t.Fatal("mixed revisions", len(rows), err)
	}
	for _, k := range keys {
		if string(rows[k].Value) != "1" {
			t.Fatal("lost row", k)
		}
	}
	db.Client.KV = hook.KV
	if got, err := db.Batch(ctx, keys); err != nil || len(got) != 0 {
		t.Fatal("stale snapshot", err)
	}
}
