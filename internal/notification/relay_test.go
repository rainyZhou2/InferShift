package notification

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"infershift/internal/fleet"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestDeliveryOrderAndRetry(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(1000, 0)
	var mu sync.Mutex
	var got []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event Event
		if r.Method != "POST" || r.URL.Path != "/v1/alerts" || json.NewDecoder(r.Body).Decode(&event) != nil || r.Header.Get("Idempotency-Key") != event.ID {
			t.Error("bad message")
		}
		mu.Lock()
		defer mu.Unlock()
		got = append(got, event.ID)
		if len(got) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	db := &testutil.Memory{}
	relay := New(db, func() time.Time { return now }, srv.URL, srv.Client().Transport.(*http.Transport).TLSClientConfig)
	add := func(resolved int64) {
		if err := store.Update(ctx, db, func(tx *store.Tx) error {
			return Enqueue(tx, "team/scope/", "east", fleet.Alarm{ID: "a", Resolved: resolved})
		}); err != nil {
			t.Fatal(err)
		}
	}
	add(0)
	if err := relay.Deliver(ctx, "a"); err == nil {
		t.Fatal("missing retry")
	}
	add(1001)
	if err := relay.Deliver(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)
	for range 2 {
		if err := relay.Deliver(ctx, "a"); err != nil {
			t.Fatal(err)
		}
	}
	keys, err := db.Scan(ctx, "notify/", "", 10)
	mu.Lock()
	defer mu.Unlock()
	if err != nil || len(keys) > 0 || len(got) != 3 || got[0] != "a-opened" || got[0] != got[1] || got[2] != "a-resolved" {
		t.Fatal(keys, err, got)
	}
}
