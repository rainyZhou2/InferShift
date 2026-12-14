package control

import (
	"encoding/json"
	"testing"
	"time"

	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestReadinessSeparatesProgressFromEmptyReservations(t *testing.T) {
	now := int64(1000)
	s := &Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(now, 0) }, Guarded: true}
	ctx := t.Context()
	if err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		for _, name := range []string{"plan", "schedule", "flow", "deliver", "watch", "stop"} {
			tx.Put("workers/"+name, map[string]int64{"current": 1005, "expired": 999})
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	read := func(want bool) {
		t.Helper()
		result, err := s.Readiness(ctx, Identity{Tenant: "team", Scope: "app"}, "")
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(result)
		if err != nil {
			t.Fatal(err)
		}
		var report struct {
			JobsReady bool
			Jobs      []struct {
				Queue   string
				Workers int
			}
		}
		if err = json.Unmarshal(data, &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Jobs) != 6 || report.JobsReady != want {
			t.Fatalf("incorrect registration health: %+v", report)
		}
		for _, job := range report.Jobs {
			if want && job.Workers != 1 || !want && job.Workers != 0 {
				t.Fatal(job)
			}
		}
	}
	report, err := s.Readiness(ctx, Identity{Tenant: "team", Scope: "app"}, "")
	if err != nil || report.JobsReady {
		t.Fatal("registration alone marked work healthy", report, err)
	}
	if err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		for _, name := range []string{"plan", "schedule", "flow", "deliver", "watch", "stop"} {
			tx.Put("worker-scan/"+name, map[string]int64{"current": 999})
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	read(true)
	now = 1005
	read(false)
}
