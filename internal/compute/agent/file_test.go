package agent

import (
	"encoding/json"
	"infershift/internal/compute"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

func TestSiteFileBindsSnapshotAndKubernetesUID(t *testing.T) {
	dir := t.TempDir()
	ep := local(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/nodes" {
			t.Error("unexpected ConfigMap fallback", r.URL.Path)
		}
		item := object{"metadata": object{"name": "worker", "uid": "n1", "labels": object{"nvidia.com/gpu.product": "A100"}, "annotations": object{"infershift.io/devices": "invalid"}},
			"status": object{"allocatable": object{"nvidia.com/gpu": "1"}, "conditions": []condition{{Type: "Ready", Status: "True"}}}}
		json.NewEncoder(w).Encode(object{"items": []object{item}})
	})
	k := kube{endpoint: ep, siteDir: dir}
	file := filepath.Join(dir, "agent.json")
	d := deviceReport{101, []compute.Device{{SKU: "A100", UUID: "gpu01", NVLink: []string{}, Healthy: true, MemoryMiB: 4096}}}
	doc := siteSnapshot{"cluster", "pool", fleet.Sample{At: 100, GPUs: 1, Healthy: true, Latency: "MISSING", Peers: []string{}}, map[string]deviceReport{"n1": d}}
	save := func() {
		if err := os.WriteFile(file, model.Canonical(doc), 0600); err != nil {
			t.Fatal(err)
		}
	}
	save()
	nodes, sample, err := k.siteInventory(t.Context(), "cluster", "pool", 102)
	if err != nil || len(nodes) != 1 || len(nodes[0].Devices) != 1 || sample.At != 100 {
		t.Fatal(nodes, sample, err)
	}
	for _, tc := range []struct {
		pool string
		now  int64
	}{{"wrong", 102}, {"pool", 1000}, {"pool", 99}} {
		if _, _, err := k.siteInventory(t.Context(), "cluster", tc.pool, tc.now); err == nil {
			t.Fatal("accepted invalid snapshot", tc)
		}
	}
	doc.Nodes["n1"] = deviceReport{101, append(d.Devices, compute.Device{SKU: "A100", UUID: "slice1", NVLink: []string{}, Parent: "gpu01", MIG: "1g.5gb", Healthy: true})}
	save()
	if _, _, err := k.siteInventory(t.Context(), "cluster", "pool", 102); err == nil {
		t.Fatal("accepted MIG missing from Kubernetes allocatable")
	}
	doc.Nodes = map[string]deviceReport{"other": d}
	save()
	if _, _, err := k.siteInventory(t.Context(), "cluster", "pool", 102); err == nil {
		t.Fatal("accepted wrong UID")
	}
	doc.Nodes = map[string]deviceReport{"n1": d}
	doc.Sample.Drained = true
	save()
	if _, _, err := k.siteInventory(t.Context(), "cluster", "pool", 102); err == nil {
		t.Fatal("accepted inferred drain")
	}
}
