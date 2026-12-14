package insights

import (
	"testing"

	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/simulation"
)

func TestCalibrationPublishInvalidateWithdraw(t *testing.T) {
	s, a, x := fixture(t)
	ctx := t.Context()
	x.MeasurementSource = "east"
	for i := range 9 {
		x.Measurements = append(x.Measurements, simulation.Measurement{Key: "engine-1", Incident: model.NewID(), At: s.Now().Unix() - 10 + int64(i), PredictedMS: 250, ActualMS: 300, PredictedTPOT: 25, ActualTPOT: 30, PredictedRPS: 100, ActualRPS: 90, Holdout: i >= 6})
	}
	for _, pool := range []string{"chat-b", "chat-c"} {
		x.Hardware = append(x.Hardware, simulation.Hardware{Pool: pool, GPU: "sku", GPUs: 4, MemoryMiB: 2048, ParametersM: 10, WeightBits: 8, TP: 2, PP: 1, KVBytesPerToken: 1024, PageTokens: 16, LinkMBps: 1000})
	}
	j, err := submit(ctx, s, a, x)
	if err != nil {
		t.Fatal(err)
	}
	if err := compute(ctx, s, platform.Domain(a)+j.ID); err != nil {
		t.Fatal(err)
	}
	d, err := detail(ctx, s, a, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	a.Subject = "reviewer"
	reviewed, err := reviewCalibration(ctx, s, a, j.ID, ReviewRequest{RequestID: "review", Action: "APPROVE", Version: d.Version, ReportHash: d.ReportHash})
	if err != nil {
		t.Fatal(err)
	}
	r := ReleaseRequest{RequestID: "publish", Action: "PUBLISH", Version: d.Version + 1, Candidate: reviewed.Candidate, ReportHash: d.ReportHash}
	a.Role = "sre"
	_, err = releaseCalibration(ctx, s, a, j.ID, r)
	checkCode(t, err, "forbidden")
	a.Role = "operator"
	bad := r
	bad.Candidate = model.Hash("other")
	_, err = releaseCalibration(ctx, s, a, j.ID, bad)
	checkCode(t, err, "candidate-mismatch")
	for _, action := range []string{"PUBLISH", "INVALIDATE", "WITHDRAW"} {
		r.Action = action
		r.RequestID = model.NewID()
		for range 2 {
			receipt, err := releaseCalibration(ctx, s, a, j.ID, r)
			if err != nil {
				t.Fatal(err)
			}
			current, b, err := s.Current(ctx, a)
			if err != nil || current != receipt.Manifest || current.CalibrationVersion != r.Version-d.Version+1 || current.Revision != current.CalibrationVersion {
				t.Fatal(action, receipt, current, err)
			}
			switch action {
			case "PUBLISH":
				if b.Drifted() {
					t.Fatal("unexpected drift")
				}
				b.Snapshot.Pools[0].Config = "replacement"
				if !b.Drifted() {
					t.Fatal("reused calibration after deployment drift")
				}
				if current.Calibration != reviewed.Candidate || b.Calibration.Profiles["engine-1"].MaxRPS != 90 {
					t.Fatal(b.Calibration)
				}
			case "INVALIDATE":
				if b.Until() > s.Now().Unix() {
					t.Fatal("invalidated calibration remains usable")
				}
			case "WITHDRAW":
				if b.Calibration.Profiles["engine-1"].MaxRPS != 100 || b.Calibration.Until <= s.Now().Unix() {
					t.Fatal("prior profile not restored")
				}
			}
		}
		r.Version++
	}
	r.RequestID = "late"
	_, err = releaseCalibration(ctx, s, a, j.ID, r)
	checkCode(t, err, "invalid-state")
}
