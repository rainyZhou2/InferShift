package compute_test

import (
	"infershift/internal/compute"
	"infershift/internal/lab"
	"testing"
	"time"
)

func TestComputeRefresh(t *testing.T) {
	t.Chdir("../..")
	ctx := t.Context()
	s, err := lab.Seed(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = lab.SeedCompute(ctx, s); err != nil {
		t.Fatal(err)
	}
	initial := s.Now()
	s.Now = func() time.Time { return initial.Add(time.Minute) }
	if err = lab.Tick(ctx, s); err != nil {
		t.Fatal(err)
	}
	if err = lab.TickCompute(ctx, s); err != nil {
		t.Fatal(err)
	}
	live, err := compute.Live(ctx, s, "team/chat-prod/")
	if err != nil || len(live) != 10 {
		t.Fatal(live, err)
	}
}
