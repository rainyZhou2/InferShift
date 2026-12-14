package compute

import (
	"testing"

	"infershift/internal/fleet"
	"infershift/internal/model"
)

func TestPrewarmStartsBeforeDemandAndCanOnlyPromoteStableReplicas(t *testing.T) {
	s, now, v := setup(t)
	d := placementSpec(t, "preheat", `{"MinReadySec":5,"Auto":{"Min":1,"Max":2,"CooldownSec":30,"TargetQueue":2,"PrewarmAt":131,"PrewarmUntil":160,"PrewarmReplicas":2}}`)
	_, err := Deploy(t.Context(), s, op, d)
	check(t, err)
	observe(t, s, now, v, 0)
	_, err = Change(t.Context(), s, op, Mutation{Header: header(1), ID: "preheat", Action: "PROMOTE"})
	code(t, err, "warmup-required")
	*now = 129
	observe(t, s, now, v, 0)
	check(t, reconcile(t.Context(), s, scope, "east"))
	work, err := Work(t.Context(), s, observer, "east")
	check(t, err)
	if work.Intents[0].Spec.Replicas != 1 {
		t.Fatal("premature preheat")
	}
	observe(t, s, now, v, 0)
	check(t, reconcile(t.Context(), s, scope, "east"))
	work, err = Work(t.Context(), s, observer, "east")
	check(t, err)
	if work.Intents[0].Spec.Replicas != 2 {
		t.Fatal("failed scheduled preheat", work)
	}
	observe(t, s, now, v, 0)
	_, err = Change(t.Context(), s, op, Mutation{Header: header(2), ID: "preheat", Action: "PROMOTE"})
	code(t, err, "warmup-required")
	*now += 4
	observe(t, s, now, v, 0)
	_, err = Change(t.Context(), s, op, Mutation{Header: header(2), ID: "preheat", Action: "PROMOTE"})
	check(t, err)
}

func TestActivePressureAndPriorityArbitrateOneRemainingCard(t *testing.T) {
	s, now, v := setup(t)
	n := &v.Nodes[0]
	n.GPUs = 3
	n.Devices = append(n.Devices, Device{UUID: "GPU-3", SKU: "A100", Healthy: true, MemoryMiB: 80000})
	*now++
	_, e := s.Fleet().Report(t.Context(), observer.FleetActor(), fleet.Report{RequestID: model.NewID(), ID: "east", Version: v.Version, Sample: fleet.Sample{At: *now, GPUs: 3, Healthy: true, Peers: []string{}}})
	check(t, e)
	observe(t, s, now, v, 0)
	for _, d := range []Deployment{
		placementSpec(t, "first", `{"Auto":{"Min":1,"Max":2,"CooldownSec":30,"TargetQueue":2,"TargetActive":1}}`),
		placementSpec(t, "urgent", `{"Auto":{"Min":1,"Max":4,"MaxStep":3,"CooldownSec":30,"TargetQueue":2,"TargetActive":1,"Priority":10}}`),
	} {
		_, err := Deploy(t.Context(), s, op, d)
		check(t, err)
	}
	*now += 30
	v.At = *now
	v.RequestID = model.NewID()
	work, err := Work(t.Context(), s, observer, "east")
	check(t, err)
	for _, i := range work.Intents {
		v.Readbacks = append(v.Readbacks, Readback{ID: i.Spec.ID, Digest: i.Digest(), Generation: 1, Actual: 1, Ready: 1, Warm: true, Measured: true, Active: 4})
	}
	_, err = Observe(t.Context(), s, observer, v)
	check(t, err)
	check(t, reconcile(t.Context(), s, scope, "east"))
	work, err = Work(t.Context(), s, observer, "east")
	check(t, err)
	if work.Reserved["urgent"] != 2 || work.Reserved["first"] != 1 {
		t.Fatal(work)
	}
}
