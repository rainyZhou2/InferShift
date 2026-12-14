package edge

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/testutil"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type round func(*http.Request) (*http.Response, error)

func (r round) RoundTrip(q *http.Request) (*http.Response, error) { return r(q) }
func TestNoSecondDeliveryAfterAmbiguousResultOrPlanChange(t *testing.T) {
	cfg := Config{Domain: "acme/chat/", Class: "gold", Anchor: "a", AuditURI: "spiffe://auditor", Slots: 8, Control: "https://control.invalid", Sites: map[string]string{"a": "https://a.invalid", "b": "https://b.invalid"}, Clients: map[string]Package{"spiffe://caller": {ID: "user", Daily: 2, RPS: 2}}}
	now := int64(100)
	var calls atomic.Int32
	v := control.Distribution{Domain: cfg.Domain, PlanID: "p", Plan: model.Hash("p"), Group: model.Hash("g"), At: 100, Until: 108, Limits: []model.Limit{{Ingress: "a", Class: "gold", Pool: "p1", RPS: 1, InFlight: 1, Bottleneck: "LINK"}, {Ingress: "b", Class: "gold", Pool: "p2", RPS: 2, InFlight: 2, Bottleneck: "LINK"}}}
	db := &testutil.Memory{}
	proxy := round(func(q *http.Request) (*http.Response, error) {
		if q.Header.Get("Authorization") != "" || q.Header.Get("X-InferShift-Plan") != v.Plan || q.GetBody != nil {
			t.Error("invalid forwarded envelope")
		}
		if calls.Add(1) == 1 {
			return nil, context.DeadlineExceeded
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("data: {\"choices\":[{\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")), Header: http.Header{"Content-Type": {"text/event-stream"}}}, nil
	})
	start := func() *Edge {
		p, err := New(cfg, db, proxy, func() time.Time { return time.Unix(now, 0) })
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := start()
	call := func(key, body string, code int) {
		t.Helper()
		q := httptest.NewRequest("POST", "https://edge.invalid/v1/chat/completions", strings.NewReader(body))
		u, _ := url.Parse("spiffe://caller")
		q.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{u}}}}}
		q.Header.Set("Content-Type", "application/json")
		q.Header.Set("Idempotency-Key", key)
		q.Header.Set("Authorization", "Bearer private")
		w := httptest.NewRecorder()
		p.ServeHTTP(w, q)
		if w.Code != code || code == 200 && !strings.HasSuffix(w.Body.String(), "data: [DONE]\n\n") {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	call("req", "{}", 503)
	if err := p.Install(v); err != nil {
		t.Fatal(err)
	}
	call("req", "{}", 502)
	p = start()
	now++
	v.At = now
	v.Group = model.Hash("new-group")
	v.Plan = model.Hash("new")
	if err := p.Install(v); err != nil {
		t.Fatal(err)
	}
	call("req", "{}", 202)
	call("req", "[1]", 409)
	call("req2", "{}", 200)
	call("req3", "{}", 429)
	now++
	call("req3", "{}", 429)
	now += 7
	call("late", "{}", 503)
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
	v.At = now
	v.Until = now + 8
	v.Limits[1].Ingress = "unknown"
	if p.Install(v) == nil {
		t.Fatal("partial group installed")
	}
}
