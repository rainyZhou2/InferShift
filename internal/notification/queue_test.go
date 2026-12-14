package notification

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestQueuePaginationAndOrderedRecovery(t *testing.T) {
	ctx := t.Context()
	db := &testutil.Memory{}
	now := time.Unix(2000, 0)
	a := control.Identity{Tenant: "team", Scope: "app", Role: "operator", Subject: "owner"}
	d := platform.Domain(a)
	phases := make(chan string, 2)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		phases <- r.Header.Get("Idempotency-Key")
		w.WriteHeader(200)
	}))
	defer srv.Close()
	relay := New(db, func() time.Time { return now }, srv.URL, srv.Client().Transport.(*http.Transport).TLSClientConfig)
	mux := http.NewServeMux()
	relay.Register(mux, &control.Service{DB: db})
	for i := range 101 {
		alarm := fleet.Alarm{ID: fmt.Sprintf("a%03d", i), Opened: int64(500 + i), Kind: "GPU", Level: "warning"}
		err := store.Update(ctx, db, func(tx *store.Tx) error {
			return Enqueue(tx, d, "east", alarm)
		})
		if err != nil {
			t.Fatal(err)
		}
		bad := relay
		bad.endpoint = ""
		for range 10 {
			if err := bad.Deliver(ctx, alarm.ID); err == nil {
				t.Fatal("expected failure")
			}
			now = now.Add(time.Hour)
		}
	}
	if err := store.Update(ctx, db, func(tx *store.Tx) error {
		if err := Enqueue(tx, d, "east", fleet.Alarm{ID: "a000", Opened: 500, Resolved: 1400, Kind: "GPU", Level: "warning"}); err != nil {
			return err
		}
		return enqueue(tx, d, "east", fleet.Alarm{ID: "event", Opened: 1490}, "ops", d+"ops/event")
	}); err != nil {
		t.Fatal(err)
	}
	type view struct {
		Failed []failedEvent
		Next   string
		Totals struct {
			Pending, Retrying, Blocked, Behind int
			Oldest                             int64
		}
	}
	get := func(q string) view {
		t.Helper()
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, platform.With(httptest.NewRequest("GET", "/v1/channels?"+q, nil), a, false))
		var v view
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &v) != nil {
			t.Fatal(w.Code, w.Body.String())
		}
		return v
	}
	first := get("state=BLOCKED")
	if first.Totals.Pending != 1 || first.Totals.Blocked != 101 || first.Totals.Behind != 1 || first.Totals.Oldest != 500 || first.Next == "" {
		t.Fatalf("wrong totals %+v, cursor %q", first.Totals, first.Next)
	}
	if ops := get("channel=ops"); ops.Totals.Pending != 1 || ops.Totals.Blocked != 0 || ops.Totals.Oldest != 1490 {
		t.Fatal(ops.Totals)
	}
	seen := map[string]bool{}
	for v := first; ; v = get("state=BLOCKED&after=" + v.Next) {
		for _, row := range v.Failed {
			if seen[row.Event.ID] {
				t.Fatal("duplicate row")
			}
			seen[row.Event.ID] = true
			if err := relay.change(ctx, a, command{Action: "RETRY", ID: row.Event.ID, RequestID: row.Event.ID}); err != nil {
				t.Fatal(err)
			}
		}
		if v.Next == "" {
			break
		}
	}
	if len(seen) != 101 {
		t.Fatal(len(seen))
	}
	for range 2 {
		if err := relay.Deliver(ctx, "a000"); err != nil {
			t.Fatal(err)
		}
	}
	if len(phases) != 2 || <-phases != "a000-opened" || <-phases != "a000-resolved" {
		t.Fatal("out of order")
	}
	if v := get(""); v.Totals.Pending != 101 || v.Totals.Blocked != 0 || v.Totals.Behind != 0 {
		t.Fatal(v.Totals)
	}
}

func TestReindexLegacyQueueOnce(t *testing.T) {
	db := &testutil.Memory{}
	r := Relay{db: db}
	ctx := t.Context()
	e := Event{ID: "x-opened", Domain: "a/b/", Alarm: fleet.Alarm{ID: "x", Opened: 850}}
	if err := store.Update(ctx, db, func(tx *store.Tx) error {
		tx.Put("outbox/x", pending{Events: []Event{e}, Attempts: 2, Due: 1110})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := r.Reindex(ctx); err != nil {
			t.Fatal(err)
		}
	}
	v, err := r.status(ctx, "a/b/", nil)
	if err != nil || len(v.Queue) != 1 || v.Totals.Retrying != 1 || v.Totals.Oldest != 850 || v.Queue[0].Due != 1110 {
		t.Fatal(v, err)
	}
}

func TestAdjacentChannelNamesDoNotSkipQueues(t *testing.T) {
	db := &testutil.Memory{}
	r := Relay{db: db}
	ctx := t.Context()
	for i := range 51 {
		channel := "ops"
		if i == 50 {
			channel = "ops-a"
		}
		id := fmt.Sprintf("id-%03d", i)
		if err := store.Update(ctx, db, func(tx *store.Tx) error {
			return enqueue(tx, "a/b/", "east", fleet.Alarm{ID: id, Opened: 1000}, channel, "a/b/"+channel+"/"+id)
		}); err != nil {
			t.Fatal(err)
		}
	}
	a, err := r.status(ctx, "a/b/", nil)
	if err != nil || a.Next == "" {
		t.Fatal(err)
	}
	b, err := r.status(ctx, "a/b/", url.Values{"after": {a.Next}})
	if err != nil || len(a.Queue)+len(b.Queue) != 51 {
		t.Fatal(len(a.Queue), len(b.Queue), err)
	}
}
