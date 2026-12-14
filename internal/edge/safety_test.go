package edge

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/testutil"
)

func upstreamConfig() Config {
	return Config{Domain: "team/chat/", Class: "chat", Anchor: "gateway", Control: "https://control.test", AuditURI: "spiffe://audit", Sites: map[string]string{"gateway": "https://region.test"}, Clients: map[string]Package{"spiffe://subscriber": {ID: "client", RPS: 4, Daily: 8}}, Slots: 4}
}

func projection(at int64) control.Distribution {
	return control.Distribution{Domain: "team/chat/", PlanID: "plan", Plan: model.Hash("plan"), Group: model.Hash("group"), At: at, Until: at + 8, Limits: []model.Limit{{Ingress: "gateway", Class: "chat", Pool: "pool", RPS: 1, InFlight: 1, Bottleneck: "LINK"}}}
}

func post(e *Edge, id, body string, headers http.Header) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
	u, _ := url.Parse("spiffe://subscriber")
	r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{u}}}}}
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", id)
	for k, vs := range headers {
		for _, s := range vs {
			r.Header.Add(k, s)
		}
	}
	w := httptest.NewRecorder()
	e.ServeHTTP(w, r)
	return w
}

func TestInvalidProjectionBounds(t *testing.T) {
	for _, change := range []func(*model.Limit){
		func(l *model.Limit) { l.Burst = 1 },
		func(l *model.Limit) { l.InFlight = 0 },
		func(l *model.Limit) { l.Retry = -1 },
		func(l *model.Limit) { l.Retry = 2 },
		func(l *model.Limit) { l.Bottleneck = "unknown" },
	} {
		e, err := New(upstreamConfig(), &testutil.Memory{}, round(nil), func() time.Time { return time.Unix(100, 0) })
		if err != nil {
			t.Fatal(err)
		}
		v := projection(100)
		change(&v.Limits[0])
		if err := e.Install(v); err == nil || e.Ready() {
			t.Error("activated invalid projection", v.Limits[0])
		}
	}
}
func TestGroupWithdrawalFencesPeersAndRestart(t *testing.T) {
	db := &testutil.Memory{}
	now := int64(100)
	fresh := func() *Edge {
		e, err := New(upstreamConfig(), db, round(func(*http.Request) (*http.Response, error) { t.Fatal("dispatched to withdrawn plan"); return nil, nil }), func() time.Time { return time.Unix(now, 0) })
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	a, b := fresh(), fresh()
	v := projection(now)
	if err := a.Install(v); err != nil {
		t.Fatal(err)
	}
	if err := b.Install(v); err != nil {
		t.Fatal(err)
	}
	deny := round(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 409, Body: http.NoBody}, nil
	})
	if err := a.Refresh(t.Context(), deny, "token"); err == nil || a.Ready() || b.Ready() {
		t.Fatal("withdrawal not enforced")
	}
	if w := post(b, "key", "{}", nil); w.Code != 503 {
		t.Fatal(w.Code)
	}
	if err := fresh().Install(v); err == nil {
		t.Fatal("old group revived after restart")
	}
	now++
	newer := projection(now)
	newer.PlanID = "next"
	newer.Plan = model.Hash("next")
	newer.Group = model.Hash("next-group")
	if err := a.Install(newer); err != nil {
		t.Fatal(err)
	}
	if err := fresh().Install(v); err == nil {
		t.Fatal("restart rolled back watermark")
	}
	newer.Limits[0].RPS++
	if err := fresh().Install(newer); err == nil {
		t.Fatal("same group changed limits")
	}
}

func TestEdgePinsClientPlanAndVerifiesTransportCompletion(t *testing.T) {
	const finished = `data: {"choices":[{"finish_reason":"stop"}]}` + "\n\n"
	const done = "data: [DONE]\n\n"
	for _, tc := range []struct {
		media, raw, state string
		status            int
	}{
		{"text/event-stream", finished + done, "FORWARDED", 200},
		{"text/event-stream", finished, "HOLD", 200},
		{"text/event-stream", finished + done + finished, "HOLD", 200},
		{"text/event-stream", done, "HOLD", 200},
		{"application/json", `{"error":"unknown"}`, "HOLD", 502},
		{"application/json", `{"output":`, "HOLD", 200},
		{"text/html", `<html>`, "HOLD", 200},
	} {
		calls := 0
		e, err := New(upstreamConfig(), &testutil.Memory{}, round(func(q *http.Request) (*http.Response, error) {
			calls++
			return &http.Response{StatusCode: tc.status, Header: http.Header{"Content-Type": {tc.media}}, Body: io.NopCloser(strings.NewReader(tc.raw))}, nil
		}), func() time.Time { return time.Unix(100, 0) })
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Install(projection(100)); err != nil {
			t.Fatal(err)
		}
		w := post(e, "call", "{}", nil)
		again := post(e, "call", "{}", nil)
		var row receipt
		if again.Code != 202 || json.Unmarshal(again.Body.Bytes(), &row) != nil || row.Status != tc.state || calls != 1 || strings.Contains(w.Body.String(), "[DONE]") != (tc.state == "FORWARDED") {
			t.Errorf("%s %q status %d receipt %s", tc.media, tc.raw, w.Code, again.Body)
		}
		if w := post(e, "stale", "{}", http.Header{"X-InferShift-Plan": {model.Hash("unapproved")}}); w.Code != 412 || calls != 1 {
			t.Error("accepted conflicting group intent")
		}
	}
}

func TestResponseBindingUnderRevocation(t *testing.T) {
	e, err := New(upstreamConfig(), &testutil.Memory{}, round(nil), func() time.Time { return time.Unix(100, 0) })
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Install(projection(100)); err != nil {
		t.Fatal(err)
	}
	if err := e.Refresh(t.Context(), round(func(*http.Request) (*http.Response, error) { return nil, context.DeadlineExceeded }), "token"); err == nil || e.Ready() {
		t.Fatal("failed poll left live steering")
	}
}

func TestUnconfirmedToolStreamReleasesNoActionableDeltas(t *testing.T) {
	const tool = `data: {"choices":[{"delta":{"tool_calls":[{"id":"call"}]}}]}` + "\n\n"
	const terminal = `data: {"choices":[{"finish_reason":"tool_calls"}]}` + "\n\n"
	const usage = `data: {"choices":[],"usage":{}}` + "\n\n"
	const done = "data: [DONE]\n\n"
	for _, raw := range []string{tool + terminal, tool + terminal + done + tool, tool + terminal + usage + usage + done, tool + terminal + usage + done} {
		resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(raw))}
		w := httptest.NewRecorder()
		pending, started, err := relay(w, resp)
		ok := raw == tool+terminal+usage+done
		if (err == nil) != ok || started || w.Body.Len() != 0 || ok && string(pending) != raw {
			t.Fatal(started, err, w.Body, string(pending))
		}
	}
}

func TestReattestationCannotReviveStalePeer(t *testing.T) {
	db := &testutil.Memory{}
	now := int64(100)
	peer := func() *Edge {
		e, err := New(upstreamConfig(), db, round(nil), func() time.Time { return time.Unix(now, 0) })
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Install(projection(now)); err != nil {
			t.Fatal(err)
		}
		return e
	}
	a, b := peer(), peer()
	if err := a.withdraw(t.Context()); err != nil {
		t.Fatal(err)
	}
	now++
	c := peer()
	if !c.Ready() || b.Ready() {
		t.Fatal("peer became ready again without a fresh projection")
	}
}
func TestPinnedDuplicateNeverReturnsDifferentPlan(t *testing.T) {
	now := int64(100)
	e, err := New(upstreamConfig(), &testutil.Memory{}, round(func(*http.Request) (*http.Response, error) { return nil, context.DeadlineExceeded }), func() time.Time { return time.Unix(now, 0) })
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Install(projection(now)); err != nil {
		t.Fatal(err)
	}
	if w := post(e, "bound", "{}", nil); w.Code != 502 {
		t.Fatal(w.Code)
	}
	now++
	v := projection(now)
	v.Plan, v.Group = model.Hash("other"), model.Hash("new-group")
	if err := e.Install(v); err != nil {
		t.Fatal(err)
	}
	if w := post(e, "bound", "{}", http.Header{"X-InferShift-Plan": {v.Plan}}); w.Code != 412 {
		t.Fatal(w.Code)
	}
}
