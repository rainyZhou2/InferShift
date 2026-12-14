package routing

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"infershift/internal/gateway"
	"infershift/internal/model"
)

func TestRemoteDistinguishesRefusalAndUnknown(t *testing.T) {
	for _, tc := range []struct {
		data    string
		refusal bool
	}{
		{`{"code":"rate-limit","requestId":"key","retryable":true}`, true},
		{`{"code":"rate-limit"}`, false},
		{`{"code":"rate-limit","requestId":"key","retryable":true}` + "\n{", false},
	} {
		remote := Remote{Gateway: "https://gateway.test", Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("Authorization") != "" || r.URL.Path != "/internal/events" {
				t.Fatal(r.URL.Path)
			}
			resp := response(tc.data)
			resp.StatusCode = 429
			return resp, nil
		})}
		err := remote.Handle(t.Context(), gateway.Event{Action: "START"})
		var fault *model.Fault
		if err == nil || (errors.As(err, &fault) && fault.Code == "rate-limit") != tc.refusal {
			t.Fatal(tc, err)
		}
	}
}
func TestApplyRejectsRollbackAndExpiredState(t *testing.T) {
	p, _, s := regionalFixture(t, func(*http.Request) (*http.Response, error) { return nil, context.Canceled }, false)
	old := s
	s.Policy.Version++
	raw := model.Canonical(s)
	source := Remote{Control: "https://control.test", Token: func() (string, error) { return "token", nil }, Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Authorization") != "Bearer token" || r.URL.Path != "/v1/routing/snapshot/plan" {
			t.Fatal(r.URL)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(raw))}, nil
	})}
	if err := source.Refresh(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	if err := p.Apply(t.Context(), old); err == nil {
		t.Fatal("watermark decreased")
	}
	if !p.Ready(t.Context()) {
		t.Fatal("missing healthy state")
	}
}
func TestStreamRequiresTerminalAndDone(t *testing.T) {
	good := "data: " + `{"choices":[{"text":"ok","finish_reason":"stop"}]}` + "\n\n"
	for _, data := range []string{"data: [DONE]\n\n", good, good + "data: [DONE]\n\n"} {
		w := httptest.NewRecorder()
		_, err := stream(w, strings.NewReader(data))
		if (err == nil) != (strings.HasPrefix(data, good) && strings.Contains(data, "[DONE]")) {
			t.Fatal(data, err)
		}
		if strings.Contains(w.Body.String(), "[DONE]") {
			t.Fatal("sent terminal before FINISH")
		}
	}
}
func TestOriginRejectsPathAndCredentials(t *testing.T) {
	for _, raw := range []string{"http://untrusted", "https://trusted/api", "https://user@trusted", "https://trusted?x=1", "https://trusted#other", "https://trusted/../"} {
		if Origin(raw) {
			t.Fatal(raw)
		}
	}
}
func TestObserverClockErrorReducesTargetDeadline(t *testing.T) {
	p, _, s := regionalFixture(t, func(*http.Request) (*http.Response, error) {
		t.Fatal("expired target reached")
		return nil, context.Canceled
	}, false)
	for i := range s.Nodes {
		s.Nodes[i].Until = 101
	}
	src := Remote{ClockErrorMS: 100, Control: "https://control.test", Token: func() (string, error) { return "token", nil }, Transport: roundTrip(func(*http.Request) (*http.Response, error) { return response(string(model.Canonical(s))), nil })}
	if err := src.Refresh(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	if w := infer(p, "expired"); w.Code != 503 {
		t.Fatal(w.Code, w.Body.String())
	}
}

type checkedGate struct {
	*gateway.Gateway
	calls int
}

func (g *checkedGate) Check(ctx context.Context, q gateway.Probe) error {
	g.calls++
	if q.Trust != 1 || !q.Serving || len(q.Bindings) == 0 {
		return context.Canceled
	}
	return nil
}
func TestManagedRefreshOnlyPublishesAfterConfirmation(t *testing.T) {
	p, g, s := regionalFixture(t, func(*http.Request) (*http.Response, error) { return response("{}"), nil }, false)
	p.cfg.Managed = true
	gate := &checkedGate{Gateway: g}
	p.gate = gate
	s.Trust = 1
	s.Policy.Version++
	source := Remote{Control: "https://control.test", Token: func() (string, error) { return "token", nil }}
	source.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Method == "GET" {
			return response(string(model.Canonical(s))), nil
		}
		if active := p.state.Load(); active != nil && active.Policy.Version == s.Policy.Version {
			t.Error("route visible before control confirmation")
		}
		return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
	})
	if err := source.Refresh(t.Context(), p); err != nil || !p.Ready(t.Context()) || gate.calls != 2 {
		t.Errorf("confirmation err=%v checks=%d", err, gate.calls)
	}
	source.Transport = roundTrip(func(*http.Request) (*http.Response, error) { return nil, context.DeadlineExceeded })
	if err := source.Refresh(t.Context(), p); err == nil || p.Ready(t.Context()) {
		t.Fatal("failed refresh retained route")
	}
}
func TestSnapshotBindingBounds(t *testing.T) {
	for _, change := range []func(*Snapshot){
		func(s *Snapshot) { s.Bindings[0].Limit.Retry = -1 },
		func(s *Snapshot) { s.Bindings[0].Limit.Retry = 2 },
		func(s *Snapshot) { s.Bindings[0].Limit.RPS = 10000001 },
		func(s *Snapshot) { s.Bindings[0].Output = 1000001 },
		func(s *Snapshot) { s.Bindings = append(s.Bindings, s.Bindings[0]) },
	} {
		p, _, s := regionalFixture(t, roundTrip(nil), false)
		change(&s)
		if err := p.Apply(t.Context(), s); err == nil {
			t.Fatal("accepted invalid snapshot", s.Bindings)
		}
	}
}

type freezeOnStart struct{ *gateway.Gateway }

func (g freezeOnStart) Handle(ctx context.Context, e gateway.Event) error {
	if err := g.Gateway.Handle(ctx, e); err != nil {
		return err
	}
	if e.Action == "START" {
		e.Action = "FREEZE"
		return g.Gateway.Handle(ctx, e)
	}
	return nil
}
func TestManagedRevocationBetweenAdmissionAndEngine(t *testing.T) {
	p, g, s := regionalFixture(t, func(*http.Request) (*http.Response, error) {
		t.Fatal("sent to frozen engine")
		return nil, context.Canceled
	}, false)
	p.cfg.Managed = true
	s.Trust = g.Trust
	for k, v := range g.Routes {
		v.RequireProof = true
		g.Routes[k] = v
	}
	p.gate = freezeOnStart{g}
	if err := p.Apply(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if w := infer(p, "held"); w.Code != 502 {
		t.Fatal(w.Code)
	}
	if rec, err := g.Read(t.Context(), s.Bindings[0].Limit); err != nil || rec.Active != 1 || !rec.Frozen {
		t.Fatal(rec, err)
	}
}
