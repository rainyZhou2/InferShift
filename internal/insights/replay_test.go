package insights

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/testutil"
)

func TestCandidateJobBindsScopeDecisionAndProof(t *testing.T) {
	s, a, x := fixture(t)
	ctx := t.Context()
	_, e := testutil.Fixture(t)
	a.Role = "sre"
	if _, err := s.Evaluate(ctx, a, e); err != nil {
		t.Fatal(err)
	}
	queue, err := s.DB.Scan(ctx, "plan/", "", 1)
	if err != nil || len(queue) != 1 {
		t.Fatal(err, queue)
	}
	if err := s.Compute(ctx, queue[0][len("plan/"):]); err != nil {
		t.Fatal(err)
	}
	p, err := s.Decision(ctx, a, e.RequestID)
	if err != nil || p.Decision.Verdict != "CANDIDATE" {
		t.Fatal(err, p.State)
	}
	x.Failure = e.Failed[0]
	x.FailureSec = 0
	x.DownSec = 6
	mux := http.NewServeMux()
	Register(mux, s)
	read := httptest.NewRequest("GET", "/v1/insights/candidates/"+e.RequestID, nil)
	out := httptest.NewRecorder()
	mux.ServeHTTP(out, platform.With(read, a, false))
	var preview struct {
		PlanID, Digest string
		Failed         []string
		Snapshot       string
	}
	if out.Code != 200 || json.Unmarshal(out.Body.Bytes(), &preview) != nil || preview.PlanID != p.ID || preview.Digest != model.Hash(p.Decision) || len(preview.Failed) != 1 || preview.Failed[0] != "idc-a" || preview.Snapshot != e.Snapshot {
		t.Fatal(out.Code, out.Body.String())
	}
	body := map[string]any{}
	if err := json.Unmarshal(model.Canonical(x), &body); err != nil {
		t.Fatal(err)
	}
	ref := map[string]any{"PlanID": p.ID, "RequestID": e.RequestID, "Digest": model.Hash(p.Decision), "PropagationMS": 250, "DrainMS": 50}
	body["Candidate"] = ref
	call := func(want int) {
		t.Helper()
		req := httptest.NewRequest("POST", "/v1/insights/jobs", bytes.NewReader(model.Canonical(body)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", x.RequestID)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, platform.With(req, a, false))
		if w.Code != want {
			t.Fatalf("want %d got %d %s", want, w.Code, w.Body.String())
		}
	}
	ref["Digest"] = model.Hash("changed")
	call(409)
	ref["Digest"] = model.Hash(p.Decision)
	call(202)
	call(202)
	if err := compute(ctx, s, platform.Domain(a)+x.RequestID); err != nil {
		t.Fatal(err)
	}
	d, err := detail(ctx, s, a, x.RequestID)
	if err != nil || d.State != "SUCCEEDED" || d.Total != 3 || d.Completed != 3 || d.Report == nil || len(d.Report.Runs) != 3 || d.Report.Runs[2].Strategy != "candidate" {
		t.Fatal(err, d.Job)
	}
	again, err := s.Decision(ctx, a, e.RequestID)
	if err != nil || again.Version != p.Version || again.Reserved {
		t.Fatal("replay changed plan", err)
	}
	a.Scope = "another"
	call(404)
}
