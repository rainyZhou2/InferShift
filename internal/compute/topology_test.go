package compute

import (
	"encoding/json"
	"testing"

	"infershift/internal/fleet"
	"infershift/internal/model"
)

func placementSpec(t *testing.T, id, fields string) Deployment {
	t.Helper()
	d := deploy(id)
	if err := json.Unmarshal([]byte(fields), &d.Spec); err != nil {
		t.Fatalf("placement constraints rejected: %v", err)
	}
	return d
}

func TestBoundTopologyAndAgentRecheck(t *testing.T) {
	s, now, v := setup(t)
	d := placementSpec(t, "nv", `{"Parallel":2,"Topology":"NUMA_NVLINK","Zone":"az1","MinMemoryMiB":80000}`)
	n := &v.Nodes[0]
	n.Zone = "az1"
	n.Devices[0].NVLink = nil
	observe(t, s, now, v, 0)
	_, err := Deploy(t.Context(), s, op, d)
	code(t, err, "insufficient-devices")
	n.Devices[0].NVLink = []string{"GPU-2"}
	n.Devices[0].NUMA = "1"
	observe(t, s, now, v, 0)
	_, err = Deploy(t.Context(), s, op, d)
	code(t, err, "insufficient-devices")
	n.Devices[0].NUMA = "0"
	observe(t, s, now, v, 0)
	_, err = Deploy(t.Context(), s, op, d)
	check(t, err)
	p, err := Work(t.Context(), s, observer, "east")
	check(t, err)
	var i struct{ Hosts []string }
	check(t, json.Unmarshal(model.Canonical(p.Intents[0]), &i))
	if len(i.Hosts) != 1 || i.Hosts[0] != "host" {
		t.Fatal("missing pinned host", i)
	}
	v.At = *now
	sample := fleet.Sample{At: *now, GPUs: 2, Healthy: true}
	if ExpansionUntil(v, p, sample) == 0 {
		t.Fatal("valid topology rejected")
	}
	n.Devices[0].MemoryMiB--
	if ExpansionUntil(v, p, sample) != 0 {
		t.Fatal("stale topology enabled growth")
	}
}

func TestMIGReservationRequiresAllocatableAndHealthyParent(t *testing.T) {
	s, now, v := setup(t)
	n := &v.Nodes[0]
	n.Devices = append(n.Devices, Device{UUID: "MIG-1", Parent: "GPU-1", SKU: "A100", MIG: "1g.10gb", Healthy: true, MemoryMiB: 10240})
	d := placementSpec(t, "slice", `{"MIG":"1g.10gb"}`)
	observe(t, s, now, v, 0)
	_, err := Deploy(t.Context(), s, op, d)
	code(t, err, "insufficient-devices")
	check(t, json.Unmarshal([]byte(`{"MIGAllocatable":{"1g.10gb":1}}`), n))
	n.Devices[0].Healthy = false
	observe(t, s, now, v, 0)
	_, err = Deploy(t.Context(), s, op, d)
	code(t, err, "insufficient-devices")
	n.Devices[0].Healthy = true
	observe(t, s, now, v, 0)
	_, err = Deploy(t.Context(), s, op, d)
	check(t, err)
	_, err = Deploy(t.Context(), s, op, placementSpec(t, "again", `{"MIG":"1g.10gb"}`))
	code(t, err, "insufficient-devices")
	_, err = Deploy(t.Context(), s, op, placementSpec(t, "whole", `{"Parallel":2}`))
	code(t, err, "insufficient-devices")
	_, err = Deploy(t.Context(), s, op, deploy("other"))
	check(t, err)
	observe(t, s, now, v, 0)
	_, err = Change(t.Context(), s, op, Mutation{Header: header(1), Action: "PROMOTE", ID: "slice"})
	check(t, err)
	targets, err := Live(t.Context(), s, scope)
	check(t, err)
	if len(targets) != 1 || targets[0].MemoryMiB != 10240 {
		t.Fatal("routed with physical rather than slice memory", targets)
	}
	snap, err := Summary(t.Context(), s, scope)
	check(t, err)
	if snap.UsedGPUs != 2 || snap.Clusters[0].Healthy != 1 || snap.Clusters[0].MemoryMiB != 160000 {
		t.Fatal(snap)
	}
}

func TestPackingPreservesExistingPodPlacement(t *testing.T) {
	r := Release{Intent: Intent{Spec: deploy("active").Spec}, Reserved: 1}
	check(t, json.Unmarshal([]byte(`{"Actual":1,"PodHosts":{"small":1}}`), &r.Observed))
	s := Snapshot{
		Hardware: []Hardware{{SKU: "A100", GPUs: 3, Reserved: 1, Bins: []int64{1, 2}, Hosts: []Host{{Name: "small", Units: 1}, {Name: "large", Units: 2}}}},
		Releases: []Release{r},
	}
	i := Intent{Spec: deploy("new").Spec}
	i.Spec.Pack = true
	if !s.bindHosts(&i) || len(i.Hosts) != 1 || i.Hosts[0] != "large" {
		t.Fatalf("selected occupied host: %v", i.Hosts)
	}
	check(t, json.Unmarshal([]byte(`{"Actual":1,"PodHosts":{"missing":1}}`), &s.Releases[0].Observed))
	if s.fits("A100") {
		t.Fatal("lost node counted as available")
	}
}

func TestIncompleteHostDistributionCannotReleaseReservation(t *testing.T) {
	s, now, v := setup(t)
	_, err := Deploy(t.Context(), s, op, deploy("main"))
	check(t, err)
	work, err := Work(t.Context(), s, observer, "east")
	check(t, err)
	b := Readback{ID: "main", Generation: 1, Digest: work.Intents[0].Digest(), Actual: 1, Ready: 1, Measured: true, Warm: true}
	check(t, json.Unmarshal([]byte(`{"PodHosts":{"host":2}}`), &b))
	*now++
	v.At = *now
	v.RequestID = model.NewID()
	v.Readbacks = []Readback{b}
	_, err = Observe(t.Context(), s, observer, v)
	code(t, err, "invalid-readback")
}

func TestMIGCannotChooseUnhealthySiblingFromSameExtendedResource(t *testing.T) {
	_, _, v := setup(t)
	n := &v.Nodes[0]
	n.MIGAllocatable = map[string]int64{"1g.10gb": 2}
	n.Devices = append(n.Devices,
		Device{UUID: "MIG-1", Parent: "GPU-1", SKU: "A100", MIG: "1g.10gb", Healthy: true, MemoryMiB: 10240},
		Device{UUID: "MIG-2", Parent: "GPU-2", SKU: "A100", MIG: "1g.10gb", Healthy: true, MemoryMiB: 10240},
	)
	n.Devices[1].Healthy = false
	s, err := summarize(v)
	check(t, err)
	if len(s.Hardware) > 0 {
		t.Fatal("advertised resources include an unhealthy parent", s.Hardware)
	}
}
