package agent

import (
	"encoding/json"
	"net/http"
	"testing"

	"infershift/internal/compute"
)

func TestMetricsBindPoolInventoryAndSourceTime(t *testing.T) {
	for _, issue := range []string{"", "warning", "duplicate", "stale", "node", "missing", "fraction", "pool", "unreported", "wrong-model"} {
		t.Run(issue, func(t *testing.T) {
			ep := local(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != "/api/v1/query" || r.URL.Query().Get("query") != `infershift_site_v1{cluster="east",inference_pool="pool"}` {
					t.Error(r.URL)
				}
				var result []object
				appendRow := func(field, value string, device bool) {
					metric := object{"__name__": "infershift_site_v1", "cluster": "east", "inference_pool": "pool", "field": field}
					if issue == "pool" {
						metric["inference_pool"] = "other"
					}
					if device {
						metric["node_uid"] = "n1"
						metric["device_uuid"] = "GPU-a"
						metric["sku"] = "A100"
						if issue == "node" {
							metric["node_uid"] = "n2"
						}
						if issue == "wrong-model" {
							metric["sku"] = "B200"
						}
					}
					result = append(result, object{"metric": metric, "value": []any{100, value}})
				}
				for k, v := range map[string]string{"sample_unixtime": "96", "gpu_count": "1", "util_percent": "40", "kv_percent": "10", "rps": "12", "ttft_ms": "250", "tpot_ms": "20", "active": "3", "healthy": "1", "drained": "0"} {
					if issue == "missing" && k == "active" {
						continue
					}
					if issue == "fraction" && k == "rps" {
						v = "0.9"
					}
					appendRow(k, v, false)
				}
				for k, v := range map[string]string{"sample_unixtime": "95", "memory_mib": "80000", "used_mib": "3749", "util_percent": "40", "healthy": "1", "whole": "1"} {
					if issue == "stale" && k == "sample_unixtime" {
						v = "23"
					}
					if issue != "unreported" {
						appendRow(k, v, true)
					}
				}
				if issue == "duplicate" {
					result = append(result, result[0])
				}
				out := object{"status": "success", "data": object{"resultType": "vector", "result": result}}
				if issue == "warning" {
					out["warnings"] = []string{"partial"}
				}
				json.NewEncoder(w).Encode(out)
			})
			nodes := []compute.Node{{UID: "n1", Product: "A100", Ready: true, GPUs: 1, Devices: []compute.Device{{UUID: "stale"}}}}
			sample, err := collect(t.Context(), ep, "east", "pool", 100, nodes)
			if issue != "" {
				if err == nil || len(nodes[0].Devices) != 0 {
					t.Fatal(issue, err, nodes)
				}
				return
			}
			if err != nil || sample.At != 96 || !sample.Healthy || sample.RPS != 12 || sample.Active != 3 || sample.TTFT != 250 || nodes[0].DevicesAt != 95 || len(nodes[0].Devices) != 1 || nodes[0].Devices[0].UsedMiB != 3749 {
				t.Fatal(err, sample, nodes)
			}
		})
	}
}
