package workflow

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestWorkflowRetainsDecisionsApprovalsAndFailedResult(t *testing.T) {
	s, a, n, r := setup(t)
	ctx := t.Context()
	b, _ := testutil.Fixture(t)
	b.Tenant, b.Scope = a.Tenant, a.Scope
	*n = b.Snapshot.AsOf
	if _, err := control.Publish(ctx, s.DB, b); err != nil {
		t.Fatal(err)
	}
	r.Steps = []Step{{Kind: "CHECK"}, {Kind: "EVALUATE"}, {Kind: "EVALUATE"}, {Kind: "DRAIN"}, {Kind: "ACTIVATE"}}
	if _, err := Change(ctx, s, a, Command{Action: "SAVE", RequestID: "update", Recipe: r}); err != nil {
		t.Fatal(err)
	}
	id, err := Change(ctx, s, a, Command{Action: "START", RequestID: "start", ID: r.ID, Version: 2})
	if err != nil {
		t.Fatal(err)
	}
	k := "team/app/" + id
	run := func() Execution {
		t.Helper()
		if err := advance(ctx, s, k); err != nil {
			t.Fatal(err)
		}
		v, err := store.Get[Execution](ctx, s.DB, "runs/"+k)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	approve := func(e Execution, who string) {
		t.Helper()
		reviewer := a
		reviewer.Subject = who
		reviewer.Role = "approver"
		if _, err := Change(ctx, s, reviewer, Command{Action: "APPROVE", ID: id, Version: e.Version, RequestID: who, Digest: e.Digest}); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		run()
	}
	first := run()
	if first.State != "APPROVAL" {
		t.Fatal(first)
	}
	approve(first, "reviewer1")
	accepted := run()
	if accepted.State != "READBACK" || accepted.Index != 3 {
		t.Fatal("advanced without readback", accepted.State, accepted.Index)
	}
	*n += 5
	if v := run(); v.State != "READBACK" {
		t.Fatal("missing observation accepted", v)
	}
	*n += 10
	confirmDrain(t, s, *n)
	if v := run(); v.Index != 4 {
		t.Fatal(v)
	}
	second := run()
	approve(second, "reviewer2")
	final := run()
	if final.State != "FAILED" {
		t.Fatal(final)
	}
	rows := final.Evidence
	if len(rows) != 5 || rows[0].SampleStatus != "MISSING" || rows[3].Digest != first.Digest || rows[3].Approver != "reviewer1" || rows[3].ReceiptID != "east" || rows[3].Readback == "" || rows[4].Approver != "reviewer2" || rows[4].Digest != second.Digest || rows[4].Result != "invalid-state" {
		t.Fatalf("incomplete evidence: %+v", rows)
	}
	for _, row := range rows[1:3] {
		proof, err := s.Evidence(ctx, a, row.Proof)
		if err != nil || model.Hash(proof) != row.Proof {
			t.Fatal(row, err)
		}
		mux := http.NewServeMux()
		Register(mux, s)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, platform.With(httptest.NewRequest("GET", "/v1/workflows/"+id+"/steps/"+row.RequestID, nil), a, false))
		var view struct{ Preview model.Decision }
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &view) != nil {
			t.Fatal(w.Code, w.Body.String())
		}
		dec := view.Preview
		if dec.RequestID != row.RequestID || dec.Proof != row.Proof {
			t.Fatal(dec)
		}
	}
}

func confirmDrain(t *testing.T, s *control.Service, now int64) {
	t.Helper()
	_, err := s.Fleet().Report(t.Context(), fleet.Actor{Domain: "team/app/", Role: "observer"}, fleet.Report{RequestID: "drain-report", ID: "east", Version: 3, Sample: fleet.Sample{At: now, GPUs: 1, Healthy: true, Drained: true}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestReadbackAfterCommittedEffectWithoutWorkerReceipt(t *testing.T) {
	s, a, n, r := setup(t)
	ctx := t.Context()
	id, err := Change(ctx, s, a, Command{RequestID: "start", Action: "START", ID: r.ID, Version: r.Version})
	if err != nil {
		t.Fatal(err)
	}
	k := "team/app/" + id
	if err := advance(ctx, s, k); err != nil {
		t.Fatal(err)
	}
	state := func() Execution {
		v, err := store.Get[Execution](ctx, s.DB, "runs/"+k)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	first := state()
	reviewer := a
	reviewer.Subject, reviewer.Role = "approver", "approver"
	if _, err := Change(ctx, s, reviewer, Command{RequestID: "accept", Action: "APPROVE", ID: id, Digest: first.Digest, Version: first.Version}); err != nil {
		t.Fatal(err)
	}
	lost := state()
	if err := process(ctx, s, &lost); err != nil {
		t.Fatal(err)
	}
	*n += 130
	if err := advance(ctx, s, k); err != nil {
		t.Fatal(err)
	}
	if got := state(); got.State != "READBACK" || got.Evidence[0].SubmittedAt != 1000 {
		t.Fatal(got)
	}
	*n += 5
	confirmDrain(t, s, *n)
	if err := advance(ctx, s, k); err != nil {
		t.Fatal(err)
	}
	got := state()
	if got.Index != 1 || got.Evidence[0].ReceiptVersion != 3 || got.Evidence[0].Result != "VERIFIED" {
		t.Fatal(got)
	}
}
