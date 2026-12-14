package issuance

import (
	"context"
	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/testutil"
	"net/http"
	"strings"
	"testing"
	"time"
)

type action func(context.Context, control.Issuance) error

func (f action) Execute(ctx context.Context, q control.Issuance) error { return f(ctx, q) }

func TestIssuerMTLS(t *testing.T) {
	serve, access := testutil.LocalTLS(t)
	q := control.Issuance{Key: "team/prod/a", Version: 1, Commands: model.Hash("abc"), Action: "issue", Issuer: "owner", KeyID: "key", Trust: 1}
	calls := make(chan bool, 4)
	origin := serve(Handler("spiffe://dispatcher", action(func(_ context.Context, req control.Issuance) error {
		calls <- true
		if req != q {
			return model.Fail(409, "unexpected-request")
		}
		return nil
	})))
	remote := Remote{Client: access("dispatcher"), Origin: origin}
	if err := remote.Execute(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	bad := Remote{Client: access("unrelated"), Origin: origin}
	if err := bad.Execute(t.Context(), q); err == nil {
		t.Fatal("unrelated peer allowed")
	}
	for _, body := range []string{"{}", strings.Repeat("x", 4097), strings.TrimSuffix(string(model.Canonical(q)), "}") + ",\"Payload\":\"arbitrary\"}"} {
		resp, err := remote.Client.Post(origin+"/internal/issue", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 400 {
			t.Fatal(resp.StatusCode)
		}
	}
	if len(calls) != 1 {
		t.Fatal("unauthorized requests reached issuer", len(calls))
	}
	remote.Origin = serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	if err := remote.Execute(t.Context(), q); err == nil {
		t.Fatal("unconfirmed success")
	}
}

func TestRenewalCapacityUnderIssueLoad(t *testing.T) {
	serve, access := testutil.LocalTLS(t)
	entered := make(chan struct{}, 16)
	release := make(chan struct{})
	origin := serve(Handler("spiffe://dispatcher", action(func(ctx context.Context, q control.Issuance) error {
		if q.Action == "issue" {
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})))
	defer close(release)
	r := Remote{Client: access("dispatcher"), Origin: origin}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	result := make(chan error, 16)
	for range 16 {
		go func() { result <- r.Execute(ctx, control.Issuance{Action: "issue"}) }()
	}
	accepted := 0
	for range 16 {
		select {
		case <-entered:
			accepted++
		case err := <-result:
			if err == nil {
				t.Fatal("unexpected issue success")
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	for _, name := range []string{"renew", "lease"} {
		if err := r.Execute(ctx, control.Issuance{Action: name}); err != nil {
			t.Fatal("renewal starved", name, accepted, err)
		}
	}
	if accepted != 14 {
		t.Fatal("unexpected issuance capacity", accepted)
	}
}
