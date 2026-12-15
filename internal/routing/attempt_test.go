package routing

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"infershift/internal/model"
)

func TestOperatorCanFindHeldAttemptBeyondScanPage(t *testing.T) {
	p, _, _ := regionalFixture(t, func(*http.Request) (*http.Response, error) { return nil, context.DeadlineExceeded }, false)
	if w := infer(p, "lost"); w.Code != 502 {
		t.Fatal(w.Code)
	}
	for _, tc := range []struct {
		query string
		code  int
	}{
		{"attempt=lost", 200}, {"attempt=absent", 404}, {"attempt=lost&after=bad", 400},
		{"attempt=lost&id=lost", 400}, {"attempt=bad%2Fid", 400}, {"attempt=lost&attempt=other", 400},
	} {
		r := httptest.NewRequest("GET", "/v1/routing/resolutions?"+tc.query, nil)
		w := httptest.NewRecorder()
		p.reviews(t.Context(), w, r)
		if w.Code != tc.code {
			t.Fatalf("%s unexpected status %d", tc.query, w.Code)
		}
		if tc.code == 200 {
			var v Trace
			if model.Decode(w.Body.Bytes(), &v) != nil || v.RequestID != "lost" || v.State != "HOLD" || v.TerminalMS == 0 {
				t.Fatalf("unexpected trace %s", w.Body.String())
			}
		}
	}
}
