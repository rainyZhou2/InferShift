package insights

import (
	"infershift/internal/partitionplan"
	"infershift/internal/testutil"
	"testing"
)

func TestPartitionReview(t *testing.T) {
	s, a, _ := fixture(t)
	b, e := testutil.Fixture(t)
	e.Mode = "Replay"
	x := PartitionRequest{RequestID: e.RequestID, Evaluation: &e}
	v, err := reviewPartitions(t.Context(), s, a, x)
	if err != nil || v.Verdict != "UNKNOWN" || v.Reason != "unverified-topology" || v.Origin != "CATALOG" {
		t.Fatal(v, err)
	}
	e.Seed++
	if _, err = reviewPartitions(t.Context(), s, a, x); err == nil {
		t.Fatal("changed replay")
	}
	x.RequestID = "import"
	x.Input = &partitionplan.Input{Bundle: b, Request: e}
	if _, err = reviewPartitions(t.Context(), s, a, x); err == nil {
		t.Fatal("ambiguous")
	}
	x.Evaluation = nil
	e.Mode = "Guarded"
	x.Input.Request = e
	if _, err = reviewPartitions(t.Context(), s, a, x); err == nil {
		t.Fatal("guarded")
	}
	e.Mode = "Replay"
	x.Input.Request = e
	v, err = reviewPartitions(t.Context(), s, a, x)
	if err != nil || v.Origin != "IMPORTED" {
		t.Fatal(v, err)
	}
	a.Role = "auditor"
	if _, err = reviewPartitions(t.Context(), s, a, x); err == nil {
		t.Fatal("auditor wrote")
	}
	rows, err := partitionHistory(t.Context(), s, a)
	if err != nil || len(rows) != 2 {
		t.Fatal(rows, err)
	}
	a.Scope = "other"
	if rows, err = partitionHistory(t.Context(), s, a); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
}
