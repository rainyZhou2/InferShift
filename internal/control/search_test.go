package control

import (
	"errors"
	"fmt"
	"infershift/internal/store"
	"testing"
	"time"
)

func TestPlanSearch(t *testing.T) {
	r := setup(t)
	p := r.advance(t, r.apply(t), "HOLD")
	r.e.Mode = "Replay"
	for i := range 53 {
		r.now = r.now.Add(time.Second)
		r.propose(t, fmt.Sprintf("replay-%d", i))
	}
	a := user("operator")
	ctx := t.Context()
	first, err := r.Plans(ctx, a, "", "", "")
	if err != nil || len(first.Plans) != 50 || first.Next == "" {
		t.Fatal(first, err)
	}
	next, err := r.Plans(ctx, a, first.Next, "HOLD", "")
	if err != nil || len(next.Plans) != 1 || next.Plans[0].ID != p.ID || next.Next != "" {
		t.Fatal(next, err)
	}
	a.Tenant = "other"
	if _, err := r.Plans(ctx, a, "", "", p.ID); !errors.Is(err, store.Missing) {
		t.Fatal(err)
	}
}
