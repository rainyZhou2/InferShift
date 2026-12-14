package simulation

import (
	"testing"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/testutil"
)

func TestCalibrationBindsTrainingRangeHardwareAndDrift(t *testing.T) {
	b, _ := testutil.Fixture(t)
	x := experiment(b)
	x.MeasurementSource = "east"
	for i, id := range []string{"a", "b", "c", "d"} {
		x.Measurements = append(x.Measurements, Measurement{Key: "engine-1", Incident: id, At: int64(i) + 100, PredictedMS: 250, ActualMS: 300, PredictedTPOT: 25, ActualTPOT: 30, PredictedRPS: 100, ActualRPS: 90, Holdout: i == 3})
	}
	for _, p := range b.Snapshot.Pools {
		x.Hardware = append(x.Hardware, Hardware{Pool: p.ID, GPU: "sku", GPUs: 4, MemoryMiB: 2048, ParametersM: 10, WeightBits: 8, TP: 2, PP: 1, KVBytesPerToken: 1024, PageTokens: 16, LinkMBps: 1000})
	}
	fits, err := x.fit(b)
	if err != nil {
		t.Fatal(err)
	}
	f := fits[0]
	if f.Status != "VALIDATED" || f.SafeRPS != 85 || f.TrainingFrom != 100 || f.TrainingTo != 102 || f.HoldoutFrom != 103 || f.HoldoutTo != 103 || f.DataHash != model.Hash(x.Measurements) || !model.Digest.MatchString(f.HardwareHash) || !model.Digest.MatchString(f.DeploymentHash) {
		t.Fatal(f)
	}
	x.Measurements[3].ActualRPS = 10
	fits, err = x.fit(b)
	if err != nil || fits[0].Status != "DRIFT" || fits[0].SafeRPS != 0 || fits[0].RPSError != 80 {
		t.Fatal(fits, err)
	}
	x.Hardware[0].GPU = "different"
	if _, err = x.fit(b); err == nil {
		t.Fatal("mixed hardware accepted for one key")
	}
}

func TestCalibrationScopeIncludesObservedHardwareDigestAndBinding(t *testing.T) {
	b, _ := testutil.Fixture(t)
	b.Snapshot.Baseline = model.Hash(b.Snapshot)
	b.Snapshot.Sources = map[string]planner.Origin{}
	for _, p := range b.Snapshot.Pools {
		b.Snapshot.Sources[p.ID] = planner.Origin{Cluster: p.ID, Binding: model.Hash("binding"), Digest: model.Hash("observation"), Watermark: b.Snapshot.AsOf, Sequence: 1, Generation: 1}
	}
	x := experiment(b)
	x.MeasurementSource = "source"
	for i, id := range []string{"a", "b", "c", "d"} {
		x.Measurements = append(x.Measurements, Measurement{Key: "engine-1", Incident: id, At: int64(i) + 100, PredictedMS: 250, ActualMS: 300, PredictedTPOT: 25, ActualTPOT: 30, PredictedRPS: 100, ActualRPS: 90, Holdout: i == 3})
	}
	hash := func() string {
		t.Helper()
		f, err := x.fit(b)
		if err != nil {
			t.Fatal(err)
		}
		return f[0].DeploymentHash
	}
	seen := map[string]bool{hash(): true}
	for _, change := range []func(){
		func() {
			q := b.Snapshot.Sources["chat-b"]
			q.Binding = model.Hash("binding-2")
			b.Snapshot.Sources["chat-b"] = q
		},
		func() {
			q := b.Snapshot.Sources["chat-b"]
			q.Digest = model.Hash("observation-2")
			b.Snapshot.Sources["chat-b"] = q
		},
		func() { b.Scope = "other" },
		func() { b.Tenant = "other" },
	} {
		change()
		d := hash()
		if seen[d] {
			t.Error("changed scope reused deployment digest")
		}
		seen[d] = true
	}
}
