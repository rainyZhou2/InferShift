package control

import (
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/topology"
	"testing"
)

func TestObservedTopology(t *testing.T) {
	r := setup(t)
	ctx := t.Context()
	cmd := SurveyChange{RequestID: model.NewID(), Action: "PREVIEW", Snapshot: r.e.Snapshot}
	if _, err := r.Survey(ctx, user("sre"), cmd); err == nil {
		t.Fatal("incomplete")
	}
	for i, p := range r.b.Snapshot.Pools {
		v := topology.Reading{RequestID: model.NewID(), Cluster: p.ID, Pool: p.ID, Generation: 2, Sequence: 1, Watermark: r.now.Unix(), Config: p.Config, Hardware: model.Hash(p), Resources: map[string]topology.Measurement{}, Edges: map[string][]string{}, Down: []string{}}
		for _, k := range p.Resources {
			x := r.b.Snapshot.Resources[k]
			v.Resources[k] = topology.Measurement{Capacity: x.Capacity, Protected: x.Protected, InFlight: 100, External: 50}
		}
		if i == 0 {
			v.Edges = map[string][]string{"tp-b": {"rank-b"}, "rank-b": {"switch-b"}, "kv-b": {"switch-b"}, "switch-b": {}}
			v.Down = []string{"switch-b"}
		}
		if _, err := r.RecordTopology(ctx, user("observer"), v); err != nil {
			t.Fatal(err)
		}
		v.RequestID = model.NewID()
		if _, err := r.RecordTopology(ctx, user("observer"), v); err == nil {
			t.Fatal("accepted stale source")
		}
	}
	preview, err := r.Survey(ctx, user("sre"), cmd)
	if err != nil {
		t.Fatal(err)
	}
	if preview.Revision != r.b.Snapshot.Revision+1 || preview.Digest == "" {
		t.Fatal(preview)
	}
	if _, b, _ := r.Current(ctx, user("sre")); b.Snapshot.Revision != r.b.Snapshot.Revision {
		t.Fatal("preview changed current")
	}
	promote := SurveyChange{RequestID: model.NewID(), Action: "PUBLISH", Snapshot: cmd.Snapshot, Digest: preview.Digest}
	if _, err := r.Survey(ctx, user("sre"), promote); err == nil {
		t.Fatal("self approval")
	}
	for range 2 {
		if _, err := r.Survey(ctx, user("approver"), promote); err != nil {
			t.Fatal(err)
		}
	}
	_, b, err := r.Current(ctx, user("sre"))
	if err != nil {
		t.Fatal(err)
	}
	if b.Snapshot.Resources["p-b"].Pending != 150 || b.Snapshot.Pools[0].Healthy || !b.Snapshot.Pools[1].Healthy {
		t.Fatalf("capacity %+v", b.Snapshot.Pools)
	}
	closure := planner.FailureClosure(b.Snapshot.Graph, []string{"switch-b"})
	if !closure["kv-b"] || !closure["chat-b"] || closure["chat-c"] {
		t.Fatal(closure)
	}
}
