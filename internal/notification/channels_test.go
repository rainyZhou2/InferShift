package notification

import (
	"crypto/tls"
	"net/http"
	"strings"
	"testing"
	"time"

	"infershift/internal/fleet"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestFanoutStaysInScopeAndDetectsRejectedPayload(t *testing.T) {
	db := &testutil.Memory{}
	relay := New(db, time.Now, "", &tls.Config{})
	a := Destination{ID: "ops", Tenant: "team", Scope: "app", Kind: "feishu", URL: "https://notify.invalid/route?key=private"}
	b := a
	b.Scope = "other"
	if err := relay.Configure([]Destination{a, b}); err != nil {
		t.Fatal(err)
	}
	if err := store.Update(t.Context(), db, func(tx *store.Tx) error {
		return relay.Queue(tx, "team/app/", "x", fleet.Alarm{ID: "event", Kind: "GPU"})
	}); err != nil {
		t.Fatal(err)
	}
	keys, err := db.Scan(t.Context(), "notify/", "", 10)
	if err != nil || len(keys) != 1 || keys[0] != "notify/team/app/ops/event" {
		t.Fatal(keys, err)
	}
	e, err := store.Get[pending](t.Context(), db, "outbox/team/app/ops/event")
	if err != nil || e.Events[0].Channel != "ops" {
		t.Fatal(e, err)
	}
	for _, kind := range []string{"feishu", "dingtalk", "wecom"} {
		if accepted(kind, strings.NewReader("{}"), e.Events[0]) || accepted(kind, strings.NewReader("{\"errcode\":1,\"code\":2}"), e.Events[0]) || !accepted(kind, strings.NewReader("{\"errcode\":0,\"code\":0}"), e.Events[0]) {
			t.Fatal(kind)
		}
		a.Kind = kind
		req, err := a.webhook(t.Context(), e.Events[0], time.Unix(1, 0))
		if err != nil || req.Method != http.MethodPost || req.Header.Get("Idempotency-Key") != "event-opened" {
			t.Fatal(err)
		}
	}
	a.URL = "http://notify.invalid"
	if err := relay.Configure([]Destination{a}); err == nil {
		t.Fatal("insecure hook")
	}
}
