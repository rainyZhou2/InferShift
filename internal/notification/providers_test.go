package notification

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func queueAlarm(t *testing.T, r Relay, a fleet.Alarm) {
	t.Helper()
	if err := store.Update(t.Context(), r.db, func(tx *store.Tx) error {
		return r.Queue(tx, "team/app/", "east", a)
	}); err != nil {
		t.Fatal(err)
	}
}

func TestPagerDutyLifecycle(t *testing.T) {
	const secret = "0123456789abcdef0123456789abcdef"
	const dedup = "sha256:ecafba53ac46d93c2ce686ff94c0b16b88d6879648eb7a4c3e575cf10c62c647"
	var attempts atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var msg struct {
			Key     string `json:"routing_key"`
			Dedup   string `json:"dedup_key"`
			Action  string `json:"event_action"`
			Payload *struct{ Source, Summary, Severity, Class string }
		}
		if req.Method != "POST" || req.URL.RequestURI() != "/v2/enqueue" ||
			json.NewDecoder(req.Body).Decode(&msg) != nil || msg.Key != secret || msg.Dedup == "" || strings.Contains(msg.Dedup, secret) {
			t.Error("invalid event or credential placement")
		}
		n := attempts.Add(1)
		if msg.Dedup != dedup {
			t.Error("different dedup keys for one incident")
		}
		if n < 4 {
			if req.Header.Get("Idempotency-Key") != "alert-opened" || msg.Action != "trigger" || msg.Payload == nil ||
				msg.Payload.Source != "team/app/east" || msg.Payload.Class != "TTFT" || msg.Payload.Severity != "critical" || !strings.Contains(msg.Payload.Summary, "TTFT") {
				t.Error("invalid trigger")
			}
		} else if req.Header.Get("Idempotency-Key") != "alert-resolved" || msg.Action != "resolve" || msg.Payload != nil {
			t.Error("invalid resolution")
		}
		w.WriteHeader(http.StatusAccepted)
		switch n {
		case 1:
			fmt.Fprint(w, `{"status":"success","dedup_key":"wrong"}`)
		case 2:
			fmt.Fprint(w, `{"status":"invalid","message":"`+secret+`"}`)
		default:
			fmt.Fprintf(w, `{"status":"success","dedup_key":%q}`, msg.Dedup)
		}
	}))
	defer srv.Close()
	now := time.Unix(1700000000, 0)
	r := New(&testutil.Memory{}, func() time.Time { return now }, "", srv.Client().Transport.(*http.Transport).TLSClientConfig)
	d := Destination{Tenant: "team", Scope: "app", ID: "ops", Kind: "pagerduty", Level: "critical", URL: srv.URL + "/v2/enqueue", Secret: secret}
	if err := r.Configure([]Destination{d}); err != nil {
		t.Fatal(err)
	}
	queueAlarm(t, r, fleet.Alarm{ID: "warn", Kind: "GPU", Level: "warning", Opened: now.Unix()})
	a := fleet.Alarm{ID: "alert", Kind: "TTFT", Level: "critical", Opened: now.Unix()}
	queueAlarm(t, r, a)
	a.Resolved = now.Unix() + 1
	queueAlarm(t, r, a)
	for i := range 4 {
		err := r.Deliver(t.Context(), "team/app/ops/alert")
		if (err != nil) != (i < 2) || strings.Contains(fmt.Sprint(err), secret) {
			t.Fatalf("unexpected result for attempt %d", i+1)
		}
		view, err := r.status(t.Context(), "team/app/", nil)
		if err != nil || len(view.Channels) != 1 || view.Channels[0].Kind != "pagerduty" ||
			strings.Contains(string(model.Canonical(view)), secret) || strings.Contains(string(model.Canonical(view)), srv.URL) ||
			len(view.Queue) != min(1, 3-i) || (i < 2 && view.Queue[0].Behind != 1) {
			t.Fatalf("incorrect or unsafe queue view after attempt %d", i+1)
		}
		now = now.Add(time.Minute)
	}
	if attempts.Load() != 4 {
		t.Fatal("unexpected call count")
	}
}

func TestChatSignaturesAndBackoff(t *testing.T) {
	for _, kind := range []string{"feishu", "dingtalk", "wecom"} {
		t.Run(kind, func(t *testing.T) {
			now := time.UnixMilli(1700000000123)
			var attempts atomic.Int32
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				n := attempts.Add(1)
				q := req.URL.Query()
				var m struct {
					Timestamp, Sign, Msgtype string
					MsgTypeFS                string `json:"msg_type"`
					Content                  struct{ Text string }
					Text                     struct{ Content string }
				}
				if q.Get("key") != "retain-me" || json.NewDecoder(req.Body).Decode(&m) != nil ||
					req.Header.Get("Idempotency-Key") != "alarm-opened" {
					t.Error("missing URL credential, event ID or body")
				}
				if kind == "feishu" {
					if m.MsgTypeFS != "text" || !strings.Contains(m.Content.Text, "alarm-opened") ||
						n == 1 && (m.Timestamp != "1700000000" || m.Sign != "fiWS2+gh28DOydAv7hzONH/mDn9+b1Y4Y5ivXWXy8vA=") {
						t.Error("bad Feishu signature or payload")
					}
				} else if m.Msgtype != "text" || !strings.Contains(m.Text.Content, "alarm-opened") ||
					kind == "dingtalk" && n == 1 && (q.Get("timestamp") != "1700000000123" || q.Get("sign") != "EuAwVSfePnVOq0cu6mnF3quJywHpp6mRkTQz01sPfuw=") ||
					kind == "wecom" && q.Has("sign") {
					t.Error("bad chat signature or payload")
				}
				if n == 1 {
					w.Header().Set("Retry-After", "45")
					w.WriteHeader(http.StatusTooManyRequests)
					fmt.Fprint(w, "retain-me")
				} else if kind == "feishu" {
					fmt.Fprint(w, `{"code":0,"msg":"success"}`)
				} else {
					fmt.Fprint(w, `{"errcode":0,"errmsg":"ok"}`)
				}
			}))
			defer srv.Close()
			r := New(&testutil.Memory{}, func() time.Time { return now }, "", srv.Client().Transport.(*http.Transport).TLSClientConfig)
			d := Destination{Tenant: "team", Scope: "app", ID: "chat", Kind: kind, URL: srv.URL + "/chat?key=retain-me"}
			if kind != "wecom" {
				d.Secret = "secret"
			}
			if err := r.Configure([]Destination{d}); err != nil {
				t.Fatal(err)
			}
			queueAlarm(t, r, fleet.Alarm{ID: "alarm", Level: "warning", Kind: "KV", Opened: now.Unix()})
			send := func() error { return r.Deliver(t.Context(), "team/app/chat/alarm") }
			if err := send(); err == nil || strings.Contains(err.Error(), "retain-me") {
				t.Fatal("unsafely handled HTTP 429")
			}
			now = now.Add(44 * time.Second)
			if err := send(); err != nil || attempts.Load() != 1 {
				t.Fatal("ignored Retry-After")
			}
			now = now.Add(time.Second)
			if err := send(); err != nil || attempts.Load() != 2 {
				t.Fatal("missing retry", err)
			}
		})
	}
}

func TestRejectedCredentialsBlockUntilManualRetry(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprint(w, "secret")
	}))
	defer srv.Close()
	r := New(&testutil.Memory{}, time.Now, "", srv.Client().Transport.(*http.Transport).TLSClientConfig)
	d := Destination{Tenant: "team", Scope: "app", ID: "ops", Kind: "wecom", URL: srv.URL + "/chat?key=secret"}
	if err := r.Configure([]Destination{d}); err != nil {
		t.Fatal(err)
	}
	queueAlarm(t, r, fleet.Alarm{ID: "alarm", Level: "warning", Kind: "GPU", Opened: 1})
	if err := r.Deliver(t.Context(), "team/app/ops/alarm"); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatal("unexpected response")
	}
	v, err := r.status(t.Context(), "team/app/", nil)
	if err != nil || len(v.Failed) != 1 || v.Failed[0].Attempts != 1 || v.Totals.Blocked != 1 {
		t.Fatal("credential rejection was retried", err)
	}
}

func TestValidateCredentialBoundaries(t *testing.T) {
	r := Relay{}
	for _, d := range []Destination{
		{Kind: "pagerduty", URL: "https://notify.invalid/v2/enqueue"},
		{Kind: "pagerduty", URL: "https://notify.invalid/v2/enqueue?key=private", Secret: "private"},
		{Kind: "pagerduty", URL: "https://user@notify.invalid/v2/enqueue", Secret: "private"},
		{Kind: "pagerduty", URL: "https://notify.invalid/v2/enqueue", Secret: "  "},
		{Kind: "wecom", URL: "https://notify.invalid", Password: "private"},
		{Kind: "dingtalk", URL: "https://notify.invalid/?key=%xy", Secret: "private"},
		{Kind: "feishu", URL: "https://notify.invalid", Secret: "private\n"},
	} {
		d.Tenant, d.Scope, d.ID = "team", "app", "ops"
		if err := r.Configure([]Destination{d}); err == nil || strings.Contains(err.Error(), "private") {
			t.Errorf("unsafe %s setup", d.Kind)
		}
	}
}

func TestProviderReceiptMustBeUnambiguous(t *testing.T) {
	for _, tc := range []struct {
		kind, raw string
		want      bool
	}{
		{"wecom", `{"errcode":400,"errcode":0}`, false},
		{"feishu", `{"code":0,"data":null,"msg":"success"}`, true},
		{"feishu", `{"code":1,"Code":0}`, false},
		{"dingtalk", `{"errcode":0}{}`, false},
		{"pagerduty", `{"status":"success","dedup_key":null}`, false},
		{"pagerduty", `{"status":"success"}`, true},
		{"pagerduty", `{"status":"failed","status":"success"}`, false},
		{"pagerduty", `{"status":"success"}` + strings.Repeat(" ", 16384), false},
	} {
		if accepted(tc.kind, strings.NewReader(tc.raw), Event{}) != tc.want {
			t.Errorf("unexpected %s receipt outcome for %.60s", tc.kind, tc.raw)
		}
	}
}

func TestProviderConfigurationLoadsUsingServiceCodec(t *testing.T) {
	raw, err := os.ReadFile("../../examples/platform/providers.json")
	if err != nil {
		t.Fatal(err)
	}
	var channels []Destination
	if err := model.Decode(raw, &channels); err != nil {
		t.Fatal(err)
	}
	var relay Relay
	if err := relay.Configure(channels); err != nil {
		t.Fatal(err)
	}
}
