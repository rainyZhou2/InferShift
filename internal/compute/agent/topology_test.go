package agent

import (
	"encoding/json"
	"net/http"
	"testing"

	"infershift/internal/compute"
	"infershift/internal/compute/engine"
	"infershift/internal/model"
)

func TestDiscoverMIGAndRequestOnlySlice(t *testing.T) {
	ep := local(func(w http.ResponseWriter, r *http.Request) {
		report := deviceReport{At: 100, Devices: []compute.Device{
			{UUID: "GPU-1", SKU: "A100", MemoryMiB: 81920, Healthy: true, NVLink: []string{}},
			{UUID: "MIG-1", SKU: "A100", MemoryMiB: 10240, Healthy: true, NVLink: []string{}, Parent: "GPU-1", MIG: "1g.10gb"},
		}}
		item := object{
			"metadata": object{"name": "gpu", "uid": "node", "labels": object{"nvidia.com/gpu.product": "A100"}, "annotations": object{"infershift.io/devices": string(model.Canonical(report))}},
			"status":   object{"allocatable": object{"nvidia.com/mig-1g.10gb": "1"}, "conditions": []object{{"type": "Ready", "status": "True"}}},
		}
		json.NewEncoder(w).Encode(object{"items": []object{item}})
	})
	nodes, err := (kube{endpoint: ep}).nodes(t.Context(), "pool", 100)
	if err != nil || len(nodes) != 1 || nodes[0].GPUs != 1 || nodes[0].MIGAllocatable["1g.10gb"] != 1 {
		t.Fatal("lost MIG parent", nodes, err)
	}
	i := compute.Intent{Spec: compute.Spec{ID: "chat", SKU: "A100", MIG: "1g.10gb", Parallel: 1, Replicas: 1}, Hosts: []string{"gpu"}}
	template := manifest(i, engine.Process{})["spec"].(object)["template"].(object)["spec"].(object)
	limits := template["containers"].([]object)[0]["resources"].(object)["limits"].(object)
	if len(limits) != 1 || limits["nvidia.com/mig-1g.10gb"] != "1" || template["affinity"] == nil {
		t.Fatal("invalid MIG placement", template)
	}
}
