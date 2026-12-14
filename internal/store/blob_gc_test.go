package store_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	client "go.etcd.io/etcd/client/v3"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func gcDB(t *testing.T) store.Etcd {
	t.Helper()
	bin := os.Getenv("ETCD_BIN")
	if bin == "" {
		t.Skip("requires ETCD_BIN")
	}
	return testutil.LocalEtcd(t, bin)("gc").(store.Etcd)
}
func largeBody() []byte {
	b := make([]byte, 1250000)
	rand.Read(b)
	return []byte(`"` + hex.EncodeToString(b) + `"`)
}
func rawRows(t *testing.T, db store.Etcd, prefix string) *client.GetResponse {
	t.Helper()
	r, err := db.Client.Get(t.Context(), db.Prefix+prefix, client.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestBlobGCProbe(t *testing.T) {
	db := gcDB(t)
	ctx := t.Context()
	if _, err := db.SweepBlobs(ctx, ""); err != nil {
		t.Fatal(err)
	}
	// Lose the final compare after every chunk has reached real etcd.
	if ok, err := db.Commit(ctx, map[string]int64{"absent": 1}, map[string][]byte{"failed": largeBody()}); ok || err != nil {
		t.Fatal("expected failed compare", ok, err)
	}
	chunks := rawRows(t, db, "@blob/")
	if chunks.Count < 2 {
		t.Fatal("no stranded chunks")
	}
	pins := rawRows(t, db, "@blob-gc/pin/")
	if pins.Count != 1 {
		t.Fatal("unpublished upload not protected by a lease", pins.Count)
	}
	if row, err := db.Get(ctx, "failed"); err != nil || row.Revision != 0 {
		t.Fatal("published despite conflict", err)
	}
	if s, err := db.SweepBlobs(ctx, ""); err != nil || s.Pinned != 1 || s.Removed != 0 {
		t.Fatal("upload lease ignored", s, err)
	}
	if _, err := db.Client.Revoke(ctx, client.LeaseID(pins.Kvs[0].Lease)); err != nil {
		t.Fatal(err)
	}
	workerCtx, stop := context.WithCancel(ctx)
	defer stop()
	var gc store.BlobGC
	done := make(chan struct{})
	go func() { defer close(done); gc.Run(workerCtx, db) }()
	deadline := time.Now().Add(2 * time.Second)
	for rawRows(t, db, "@blob/").Count != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	stop()
	<-done
	var metrics strings.Builder
	gc.WriteMetrics(&metrics)
	if !strings.Contains(metrics.String(), fmt.Sprintf("infershift_blob_gc_chunks_removed_total %d\n", chunks.Count)) ||
		rawRows(t, db, "@blob-gc/pending/").Count != 0 || rawRows(t, db, "@blob/").Count != 0 {
		t.Fatal(metrics.String())
	}
	if s, err := db.SweepBlobs(ctx, ""); err != nil || s.Candidates != 0 {
		t.Fatal(s, err)
	}
}

func expirePins(t *testing.T, db store.Etcd) {
	t.Helper()
	for _, kv := range rawRows(t, db, "@blob-gc/pin/").Kvs {
		if _, err := db.Client.Revoke(t.Context(), client.LeaseID(kv.Lease)); err != nil {
			t.Fatal(err)
		}
	}
}

func failedUpload(t *testing.T, db store.Etcd, body []byte) {
	t.Helper()
	if ok, err := db.Commit(t.Context(), map[string]int64{"absent": 1}, map[string][]byte{"lost": body}); ok || err != nil {
		t.Fatal("lost compare", ok, err)
	}
}

// Interleave another real etcd operation between ticket selection and marking.
type beforeMark struct {
	client.KV
	prefix string
	action func()
}

func (h *beforeMark) Get(ctx context.Context, key string, opts ...client.OpOption) (*client.GetResponse, error) {
	if key == h.prefix && h.action != nil {
		action := h.action
		h.action = nil
		action()
	}
	return h.KV.Get(ctx, key, opts...)
}

func TestBlobGCConcurrentPublish(t *testing.T) {
	db := gcDB(t)
	ctx := t.Context()
	if _, err := db.SweepBlobs(ctx, ""); err != nil {
		t.Fatal(err)
	}
	data := largeBody()
	failedUpload(t, db, data)
	expirePins(t, db)
	hook := &beforeMark{KV: db.Client.KV, prefix: db.Prefix}
	db.Client.KV = hook
	hook.action = func() {
		if ok, err := db.Commit(ctx, nil, map[string][]byte{"first": data, "second": data}); !ok || err != nil {
			t.Fatal("republish", ok, err)
		}
	}
	if s, err := db.SweepBlobs(ctx, ""); err != nil || s.Conflicts != 1 || s.Removed != 0 {
		t.Fatal(s, err)
	}
	if rawRows(t, db, "@blob-gc/pin/").Count != 0 || rawRows(t, db, "@blob-gc/pending/").Count != 0 {
		t.Fatal("published upload leaked tickets")
	}
	failedUpload(t, db, data)
	expirePins(t, db)
	if s, err := db.SweepBlobs(ctx, ""); err != nil || s.Referenced != 1 || s.Removed != 0 {
		t.Fatal(s, err)
	}
	for _, k := range []string{"first", "second"} {
		if r, err := db.Get(ctx, k); err != nil || !bytes.Equal(r.Value, data) {
			t.Fatal("lost shared content", k, err)
		}
	}
}

func TestBlobGCAbortsPartialMark(t *testing.T) {
	db := gcDB(t)
	ctx := t.Context()
	if _, err := db.SweepBlobs(ctx, ""); err != nil {
		t.Fatal(err)
	}
	failedUpload(t, db, largeBody())
	expirePins(t, db)
	count := rawRows(t, db, "@blob/").Count
	hook := &beforeMark{KV: db.Client.KV, prefix: db.Prefix}
	db.Client.KV = hook
	hook.action = func() {
		r, err := db.Client.Put(ctx, db.Prefix+"head", "fresh")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Client.Compact(ctx, r.Header.Revision); err != nil {
			t.Fatal(err)
		}
	}
	if s, err := db.SweepBlobs(ctx, ""); err == nil || s.Removed != 0 {
		t.Fatal("compacted snapshot used", s, err)
	}
	for _, k := range []string{"bad", "@blob-gc/pin/suspect"} {
		if _, err := db.Client.Put(ctx, db.Prefix+k, "\x00b1short"); err != nil {
			t.Fatal(err)
		}
		if s, err := db.SweepBlobs(ctx, ""); err == nil || s.Removed != 0 || rawRows(t, db, "@blob/").Count != count {
			t.Fatal(k, s, err)
		}
		if _, err := db.Client.Delete(ctx, db.Prefix+k); err != nil {
			t.Fatal(err)
		}
	}
	// A write to an existing chunk after the reference snapshot fences deletion too.
	key := string(rawRows(t, db, "@blob/").Kvs[0].Key)
	hook.action = func() {
		if _, err := db.Client.Put(ctx, key, "changed"); err != nil {
			t.Fatal(err)
		}
	}
	if s, err := db.SweepBlobs(ctx, ""); err != nil || s.Conflicts != 1 || s.Removed != 0 {
		t.Fatal("new chunk deleted", s, err)
	}
	if s, err := db.SweepBlobs(ctx, ""); err != nil || s.Removed != 1 || s.Chunks != count {
		t.Fatal(s, err)
	}
}

func TestBlobGCLegacyPaginationAndRestart(t *testing.T) {
	db := gcDB(t)
	ctx := t.Context()
	var ops []client.Op
	for i := 0; i < 75; i++ {
		value := fmt.Sprintf("legacy-%03d", i)
		d := fmt.Sprintf("%x", sha256.Sum256([]byte(value)))
		ops = append(ops, client.OpPut(db.Prefix+"@blob/"+d+"/0000", value))
		if i == 0 {
			ops = append(ops, client.OpPut(db.Prefix+"live", "\x00b1"+d))
		}
	}
	if _, err := db.Client.Txn(ctx).Then(ops...).Commit(); err != nil {
		t.Fatal(err)
	}
	if s, err := db.SweepBlobs(ctx, ""); err != nil || s.Pinned != 64 || s.Removed != 0 {
		t.Fatal(s, err)
	}
	// A new client must resume the import checkpoint, including a later page.
	conn, err := client.New(client.Config{Endpoints: db.Client.Endpoints(), DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	next := store.Etcd{Client: conn, Prefix: db.Prefix}
	s, err := next.SweepBlobs(ctx, "")
	if err != nil || s.Pinned != 64 || s.Next == "" || rawRows(t, db, "@blob-gc/pending/").Count != 75 {
		t.Fatal(s, err)
	}
	expirePins(t, db)
	// Keep the first page pinned while collecting the tail.
	lease, err := conn.Grant(ctx, 60)
	if err != nil {
		t.Fatal(err)
	}
	first := rawRows(t, db, "@blob-gc/pending/")
	var ids []string
	for _, kv := range first.Kvs[:64] {
		ids = append(ids, strings.TrimPrefix(string(kv.Key), db.Prefix+"@blob-gc/pending/"))
	}
	if _, err := conn.Put(ctx, db.Prefix+"@blob-gc/pin/active", strings.Join(ids, ","), client.WithLease(lease.ID)); err != nil {
		t.Fatal(err)
	}
	tail, err := next.SweepBlobs(ctx, s.Next)
	if err != nil || tail.Removed+tail.Referenced != 11 || tail.Next != "" {
		t.Fatal(tail, err)
	}
	expirePins(t, db)
	head, err := db.SweepBlobs(ctx, "")
	if err != nil || head.Removed+tail.Removed != 74 || head.Referenced+tail.Referenced != 1 {
		t.Fatal(head, tail, err)
	}
	if row, err := db.Get(ctx, "live"); err != nil || string(row.Value) != "legacy-000" || rawRows(t, db, "@blob/").Count != 1 {
		t.Fatal(row, err)
	}
}

func TestBlobGCReservedWrites(t *testing.T) {
	db := gcDB(t)
	for key, value := range map[string][]byte{"ordinary": []byte("\x00b1" + strings.Repeat("0", 64)), "@blob-gc/import": []byte("done"), "@blob/invalid/0000": nil} {
		if ok, err := db.Commit(t.Context(), nil, map[string][]byte{key: value}); ok || err == nil {
			t.Errorf("raw physical write accepted %s", key)
		}
	}
}

// Revoke on the second block or just before the final publication transaction.
type expireOnTxn struct {
	client.KV
	hook func()
}

func (h *expireOnTxn) Txn(ctx context.Context) client.Txn {
	if h.hook != nil {
		h.hook()
	}
	return h.KV.Txn(ctx)
}

func TestBlobGCExpiredWriterCannotResume(t *testing.T) {
	db := gcDB(t)
	ctx := t.Context()
	if _, err := db.SweepBlobs(ctx, ""); err != nil {
		t.Fatal(err)
	}
	h := &expireOnTxn{KV: db.Client.KV}
	db.Client.KV = h
	for _, count := range []int64{1, 3} {
		body := make([]byte, 1100000)
		rand.Read(body)
		body[0] = '!'
		expired := false
		h.hook = func() {
			if rawRows(t, db, "@blob/").Count == count {
				h.hook = nil
				expirePins(t, db)
				expired = true
			}
		}
		if ok, err := db.Commit(ctx, nil, map[string][]byte{"never": body}); ok || err != nil || !expired {
			t.Fatal("stale writer", ok, err, expired)
		}
		if rawRows(t, db, "never").Count != 0 {
			t.Fatal("expired writer published")
		}
		if s, err := db.SweepBlobs(ctx, ""); err != nil || s.Chunks != count {
			t.Fatal("appended after expiry", s, err)
		}
	}
}

func TestBlobGCLargeTransactionAndReplicas(t *testing.T) {
	db := gcDB(t)
	ctx := t.Context()
	if _, err := db.SweepBlobs(ctx, ""); err != nil {
		t.Fatal(err)
	}
	reads := map[string]int64{}
	writes := map[string][]byte{}
	for i := range 120 {
		key := fmt.Sprintf("row/%03d", i)
		body := make([]byte, 10400)
		rand.Read(body)
		body[0] = '!'
		writes[key] = body
		reads[key] = 0
	}
	if ok, err := db.Commit(ctx, reads, writes); !ok || err != nil {
		t.Fatal("publication budget", ok, err)
	}
	tickets := rawRows(t, db, "@blob-gc/pending/").Count
	if tickets <= 8 {
		t.Fatal("expected deferred cleanup", tickets)
	}
	expirePins(t, db)
	if s, err := db.SweepBlobs(ctx, ""); err != nil || s.Referenced != tickets || s.Removed != 0 {
		t.Fatal(s, err)
	}
	failedUpload(t, db, largeBody())
	expirePins(t, db)
	result := make(chan store.BlobSweep, 3)
	for range 3 {
		go func() {
			s, err := db.SweepBlobs(ctx, "")
			if err != nil {
				t.Error(err)
			}
			result <- s
		}()
	}
	var removed int64
	for range 3 {
		removed += (<-result).Removed
	}
	if removed != 1 || rawRows(t, db, "@blob-gc/pending/").Count != 0 {
		t.Fatal("collector race", removed)
	}
	for k, want := range writes {
		if row, err := db.Get(ctx, k); err != nil || !bytes.Equal(row.Value, want) {
			t.Fatal("live pointer lost", k, err)
		}
	}
}

func TestBlobGCScopeAndUnknownLayout(t *testing.T) {
	db := gcDB(t)
	ctx := t.Context()
	invalid := store.Etcd{Client: db.Client}
	if _, err := invalid.SweepBlobs(ctx, ""); err == nil {
		t.Fatal("unscoped scan")
	}
	if _, err := db.SweepBlobs(ctx, "bad"); err == nil {
		t.Fatal("invalid cursor")
	}
	if _, err := db.SweepBlobs(ctx, ""); err != nil {
		t.Fatal(err)
	}
	failedUpload(t, db, largeBody())
	expirePins(t, db)
	d := strings.TrimPrefix(string(rawRows(t, db, "@blob-gc/pending/").Kvs[0].Key), db.Prefix+"@blob-gc/pending/")
	bad := db.Prefix + "@blob/" + d + "/metadata"
	if _, err := db.Client.Put(ctx, bad, "unknown"); err != nil {
		t.Fatal(err)
	}
	start := rawRows(t, db, "@blob/").Count
	if s, err := db.SweepBlobs(ctx, ""); err == nil || s.Removed != 0 || rawRows(t, db, "@blob/").Count != start {
		t.Fatal("unknown key deleted", s, err)
	}
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := db.SweepBlobs(ctx, ""); err == nil {
		t.Fatal("cancellation ignored")
	}
}

// A full day of synthetic receipt rows tests the collector's actual scan
// deadline independently of the wall-clock soak. Only use a disposable member.
func TestBlobGCDayHistory(t *testing.T) {
	if os.Getenv("INFERSHIFT_LARGE_TEST") != "1" {
		t.Skip("requires INFERSHIFT_LARGE_TEST=1")
	}
	db := gcDB(t)
	ctx := t.Context()
	if _, err := db.SweepBlobs(ctx, ""); err != nil {
		t.Fatal(err)
	}
	const sites, windows = 100, 2881
	for window := range windows {
		writes := make(map[string][]byte, sites)
		for i := range sites {
			key := fmt.Sprintf("report-receipts/team/chat-prod/site-%03d/beat-%06d", i, window)
			writes[key] = fmt.Appendf(nil, `{"Hash":"sha256:%x","Result":{"ID":"site-%03d","State":"ACTIVE","Version":2}}`, sha256.Sum256([]byte(key)), i)
		}
		if ok, err := db.Commit(ctx, nil, writes); err != nil || !ok {
			t.Fatal(window, err)
		}
	}
	live := largeBody()
	if ok, err := db.Commit(ctx, nil, map[string][]byte{"z-last": live}); err != nil || !ok {
		t.Fatal(err)
	}
	failedUpload(t, db, live)
	failedUpload(t, db, largeBody())
	expirePins(t, db)
	pass, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	start := time.Now()
	s, err := db.SweepBlobs(pass, "")
	if err != nil || s.Referenced != 1 || s.Removed != 1 || s.Chunks < 2 {
		t.Fatal(s, err)
	}
	t.Logf("swept %d synthetic receipts in %s, retained %d live object, removed %d chunks", sites*windows, time.Since(start), s.Referenced, s.Chunks)
	if row, err := db.Get(ctx, "z-last"); err != nil || !bytes.Equal(row.Value, live) {
		t.Fatal("late reference lost", err)
	}
	resp, err := db.Client.Get(ctx, db.Prefix+"report-receipts/", client.WithPrefix(), client.WithCountOnly())
	if err != nil || resp.Count != sites*windows {
		t.Fatal("receipts changed", err)
	}
}

type truncatedValues struct {
	client.KV
	start string
}

func (k truncatedValues) Get(ctx context.Context, key string, opts ...client.OpOption) (*client.GetResponse, error) {
	resp, err := k.KV.Get(ctx, key, opts...)
	if err == nil && key == k.start && len(resp.Kvs) > 0 && len(resp.Kvs[0].Value) > 0 {
		resp.Kvs = resp.Kvs[:len(resp.Kvs)-1]
		resp.More = false
	}
	return resp, err
}

func TestBlobGCIncompleteSegment(t *testing.T) {
	db := gcDB(t)
	ctx := t.Context()
	if _, err := db.SweepBlobs(ctx, ""); err != nil {
		t.Fatal(err)
	}
	body := largeBody()
	if ok, err := db.Commit(ctx, nil, map[string][]byte{"z-last": body}); err != nil || !ok {
		t.Fatal(err)
	}
	failedUpload(t, db, body)
	expirePins(t, db)
	db.Client.KV = truncatedValues{db.Client.KV, client.GetPrefixRangeEnd(db.Prefix + "@blob/")}
	if s, err := db.SweepBlobs(ctx, ""); err == nil || s.Removed != 0 {
		t.Fatalf("accepted truncated mark: %+v, %v", s, err)
	}
	if r, err := db.Get(ctx, "z-last"); err != nil || !bytes.Equal(r.Value, body) {
		t.Fatal("lost live value", err)
	}
}
