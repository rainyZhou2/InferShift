package insights

import (
	"infershift/internal/control"
	"infershift/internal/platform"
	"infershift/internal/store"
	"testing"
)

func TestDrillsSurviveRestartAndRejectReplaysAcrossScope(t *testing.T) {
	s, a, x := fixture(t)
	ctx := t.Context()
	spec := DrillSpec{"trial", x.Snapshot, "chat", []string{"power-c", "idc-a"}, 40, 9900}
	d, err := startDrill(ctx, s, a, spec)
	if err != nil || d.State != "QUEUED" {
		t.Fatal(d, err)
	}
	key := platform.Domain(a) + spec.RequestID
	restarted := control.Service{DB: s.DB, Now: s.Now}
	if err = advanceDrill(ctx, &restarted, key); err != nil {
		t.Fatal(err)
	}
	if err = advanceDrill(ctx, &restarted, key); err != nil {
		t.Fatal(err)
	}
	out, err := readDrill(ctx, s, a, d.RequestID)
	if err != nil || out.State != "DONE" || len(out.Records) != 2 || out.Records[0].Result.Predicted.Logical != 1200 || out.Records[0].Result.TraceHash != out.Records[1].Result.TraceHash {
		t.Fatal(out.State, err)
	}
	first, err := startDrill(ctx, s, a, spec)
	if err != nil || first.Version != d.Version {
		t.Fatal(first, err)
	}
	spec.ThresholdBPS++
	_, err = startDrill(ctx, s, a, spec)
	checkCode(t, err, "idempotency-conflict")
	a.Scope = "another"
	if _, err := readDrill(ctx, s, a, d.RequestID); err != store.Missing {
		t.Fatal(err)
	}
}
func TestDrillStopIsDurable(t *testing.T) {
	s, a, x := fixture(t)
	ctx := t.Context()
	spec := DrillSpec{"trial", x.Snapshot, "chat", []string{"power-c", "power-c"}, 40, 9900}
	_, err := startDrill(ctx, s, a, spec)
	checkCode(t, err, "invalid-drill")
	spec.Domains[1] = "idc-a"
	d, err := startDrill(ctx, s, a, spec)
	if err != nil {
		t.Fatal(err)
	}
	_, err = stopDrill(ctx, s, a, d.RequestID, Cancel{"stop", d.Version})
	if err != nil {
		t.Fatal(err)
	}
	if err = advanceDrill(ctx, s, platform.Domain(a)+d.RequestID); err != nil {
		t.Fatal(err)
	}
	out, err := readDrill(ctx, s, a, d.RequestID)
	if err != nil || out.State != "STOPPED" || len(out.Records) > 0 {
		t.Fatal(out.State, err)
	}
}
