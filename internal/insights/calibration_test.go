package insights

import (
	"errors"
	"testing"

	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/simulation"
	"infershift/internal/store"
)

func TestCalibrationReviewBindsReportAndRequiresIndependentActor(t *testing.T) {
	s, a, x := fixture(t)
	ctx := t.Context()
	x.MeasurementSource = "source"
	for i, id := range []string{"a", "b", "c", "d"} {
		x.Measurements = append(x.Measurements, simulation.Measurement{Key: "engine-1", Incident: id, At: int64(i) + 100, PredictedMS: 250, ActualMS: 300, PredictedTPOT: 25, ActualTPOT: 30, PredictedRPS: 100, ActualRPS: 90, Holdout: i == 3})
	}
	for _, pool := range []string{"chat-b", "chat-c"} {
		x.Hardware = append(x.Hardware, simulation.Hardware{Pool: pool, GPU: "sku", GPUs: 4, MemoryMiB: 2048, ParametersM: 10, WeightBits: 8, TP: 2, PP: 1, KVBytesPerToken: 1024, PageTokens: 16, LinkMBps: 1000})
	}
	j, err := submit(ctx, s, a, x)
	if err != nil {
		t.Fatal(err)
	}
	key := platform.Domain(a) + j.ID
	if err := compute(ctx, s, key); err != nil {
		t.Fatal(err)
	}
	d, err := detail(ctx, s, a, j.ID)
	if err != nil || d.Report == nil || d.ReportHash != model.Hash(d.Report) || d.Review != nil {
		t.Fatal(d.Job, err)
	}
	r := ReviewRequest{RequestID: "review", Action: "APPROVE", Version: d.Version, ReportHash: d.ReportHash}
	_, err = reviewCalibration(ctx, s, a, j.ID, r)
	checkCode(t, err, "independent-review-required")
	a.Subject = "reviewer"
	foreign := a
	foreign.Scope = "other"
	if _, err := reviewCalibration(ctx, s, foreign, j.ID, r); !errors.Is(err, store.Missing) {
		t.Fatal("cross-scope review accepted", err)
	}
	bad := r
	bad.ReportHash = model.Hash("different")
	_, err = reviewCalibration(ctx, s, a, j.ID, bad)
	checkCode(t, err, "report-mismatch")
	for range 2 {
		review, err := reviewCalibration(ctx, s, a, j.ID, r)
		if err != nil || review.Actor != a.Subject || review.Action != "APPROVE" {
			t.Fatal(review, err)
		}
	}
	d, err = detail(ctx, s, a, j.ID)
	if err != nil || d.Review == nil || d.Review.ReportHash != d.ReportHash || d.Version != r.Version+1 {
		t.Fatal(d.Job, err)
	}
	current, b, err := s.Current(ctx, a)
	if err != nil || current != j.Manifest || b.Calibration.Profiles["engine-1"].MaxRPS != 100 {
		t.Fatal("review modified authoritative catalog")
	}
	for _, prefix := range []string{"ledger/", "plans/", "commands/"} {
		if keys, err := s.DB.Scan(ctx, prefix, "", 1); err != nil || len(keys) != 0 {
			t.Fatal("review acquired execution authority", keys, err)
		}
	}
	if !model.Digest.MatchString(d.Review.Candidate) {
		t.Fatal("independent approval did not stage a revision")
	}
	_, err = releaseCalibration(ctx, s, a, j.ID, ReleaseRequest{RequestID: "publish", Version: d.Version, Action: "PUBLISH", Candidate: d.Review.Candidate, ReportHash: d.ReportHash})
	checkCode(t, err, "calibration-unverified")
	d.Report.Fits[0].MaxRPS++
	if err := store.Update(ctx, s.DB, func(tx *store.Tx) error { tx.Put("experiment-report/"+key, d.Report); return nil }); err != nil {
		t.Fatal(err)
	}
	_, err = detail(ctx, s, a, j.ID)
	checkCode(t, err, "report-mismatch")
}
