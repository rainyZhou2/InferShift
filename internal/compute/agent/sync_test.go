package agent

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"infershift/internal/compute"
	"infershift/internal/compute/engine"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/testutil"
	"infershift/internal/transport"
)

func TestSyncFromUnregisteredCluster(t *testing.T) {
	ctx := t.Context()
	now := time.Now().Unix()
	s := &control.Service{DB: &testutil.Memory{}, Now: time.Now}
	observer := control.Identity{Tenant: "org", Scope: "team", Subject: "trusted", Role: "observer"}
	operator := control.Identity{Tenant: "org", Scope: "team", Subject: "admin", Role: "operator"}
	permit := compute.Permit{Header: compute.Header{RequestID: model.NewID()}, Config: fleet.Config{ID: "c1", Name: "east", Region: "cn", Pool: "east", Source: observer.Subject, Engine: "vllm"}, Rules: fleet.Thresholds{Util: 85, KV: 90, TTFT: 1000, TPOT: 100}, UID: "uid-1"}
	if _, err := compute.Authorize(ctx, s, operator, permit); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	compute.Register(mux, s)
	mux.HandleFunc("POST /v1/telemetry", func(w http.ResponseWriter, r *http.Request) {
		var q fleet.Report
		if err := transport.Body(w, r, &q); err != nil {
			t.Fatal(err)
		}
		if q.RequestID != r.Header.Get("Idempotency-Key") || r.Header.Get("If-Match") != "\"1\"" {
			t.Fatal("unbound telemetry")
		}
		if _, err := s.Fleet().Report(ctx, observer.FleetActor(), q); err != nil {
			t.Fatal(err)
		}
		transport.JSON(w, 200, true)
	})
	controller := local(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, platform.With(r, observer, false))
	})
	kubeapi := local(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Fatal("unexpected write")
		}
		switch r.URL.Path {
		case "/api/v1/namespaces/kube-system":
			w.Write([]byte(`{"metadata":{"uid":"uid-1"}}`))
		case "/api/v1/nodes":
			d := deviceReport{At: now, Devices: []compute.Device{{UUID: "GPU-1", SKU: "A100", Healthy: true, NVLink: []string{}, MemoryMiB: 40000}}}
			json.NewEncoder(w).Encode(object{"items": []object{{"metadata": object{"uid": "n1", "name": "gpu", "labels": object{"nvidia.com/gpu.product": "A100"}, "annotations": object{"infershift.io/devices": string(model.Canonical(d))}}, "status": object{"allocatable": object{"nvidia.com/gpu": "1"}, "conditions": []condition{{Type: "Ready", Status: "True"}}}}}})
		case "/api/v1/namespaces/workload/configmaps/infershift-telemetry":
			sample := fleet.Sample{At: time.Now().Unix(), Healthy: true, GPUs: 1, Peers: []string{}}
			json.NewEncoder(w).Encode(object{"data": object{"sample.json": string(model.Canonical(sample))}})
		default:
			t.Fatal("unexpected request", r.URL)
		}
	})
	app := Agent{cluster: "c1", control: controller, k: kube{namespace: "workload", endpoint: kubeapi}}
	if err := app.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	v, err := compute.Summary(ctx, s, "org/team/")
	if err != nil || len(v.Clusters) != 1 || v.Clusters[0].Healthy != 1 || v.Clusters[0].MemoryMiB != 40000 {
		t.Fatal(v, err)
	}
	list, err := s.Fleet().List(ctx, "org/team/")
	if err != nil || len(list) != 1 || list[0].State != "REGISTERED" || !list[0].CanActivate(s.Now().Unix()) {
		t.Fatal(list, err)
	}
}

func TestNoGrowthWithoutLocalCapacity(t *testing.T) {
	for _, mode := range []string{"missing", "stale", "wrong-sku", "mismatch", "no-reservation", "insufficient", "valid", "shrink", "grow", "shrink-draining", "shrink-maintenance", "grow-maintenance"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Now().Unix()
			i := compute.Intent{Spec: compute.Spec{ID: "chat", Cluster: "east", Model: "chat", Version: "v1", SKU: "A100", Parallel: 1, Replicas: 1, Stage: "unified"}, Artifact: compute.Artifact{Engine: "vllm", Image: "registry/chat@sha256:" + strings.Repeat("a", 64)}, Generation: 1, Pool: "pool"}
			old := i
			switch mode {
			case "shrink", "shrink-draining", "shrink-maintenance":
				i.Generation = 2
				i.Spec.Replicas = 0
			case "grow", "grow-maintenance":
				i.Generation = 2
				i.Spec.Replicas = 2
			case "insufficient":
				i.Spec.Parallel = 2
			}
			reserved := map[string]int64{"chat": max(1, i.Spec.Parallel*i.Spec.Replicas)}
			if mode == "no-reservation" {
				delete(reserved, "chat")
			}
			state := "ACTIVE"
			if strings.HasSuffix(mode, "-draining") {
				state = "DRAINING"
			}
			if strings.HasSuffix(mode, "-maintenance") {
				state = "MAINTENANCE"
			}
			control := local(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" {
					json.NewEncoder(w).Encode(object{"Generation": 2, "State": state, "UID": "uid", "Pool": "pool", "Intents": []compute.Intent{i}, "Reserved": reserved})
					return
				}
				json.NewEncoder(w).Encode(true)
			})
			writes := []string{}
			api := local(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" {
					writes = append(writes, r.Method)
					json.NewEncoder(w).Encode(object{})
					return
				}
				switch r.URL.Path {
				case "/api/v1/namespaces/kube-system":
					w.Write([]byte(`{"metadata":{"uid":"uid"}}`))
				case "/api/v1/nodes":
					d := deviceReport{At: now, Devices: []compute.Device{{UUID: "GPU-1", SKU: "A100", Healthy: true, NVLink: []string{}, MemoryMiB: 40000}}}
					switch mode {
					case "missing", "grow", "shrink":
						d.Devices = []compute.Device{}
					case "stale":
						d.At -= compute.Freshness
					case "wrong-sku":
						d.Devices[0].SKU = "H100"
					}
					json.NewEncoder(w).Encode(object{"items": []object{{"metadata": object{"uid": "n1", "name": "gpu", "labels": object{"nvidia.com/gpu.product": "A100"}, "annotations": object{"infershift.io/devices": string(model.Canonical(d))}}, "status": object{"allocatable": object{"nvidia.com/gpu": "1"}, "conditions": []condition{{Type: "Ready", Status: "True"}}}}}})
				case "/api/v1/namespaces/workload/configmaps/infershift-telemetry":
					sample := fleet.Sample{At: now, Healthy: true, GPUs: 1, Peers: []string{}}
					if mode == "mismatch" {
						sample.GPUs = 2
					}
					json.NewEncoder(w).Encode(object{"data": object{"sample.json": string(model.Canonical(sample))}})
				default:
					if i.Generation > 1 {
						p, _ := engine.Lookup(old.Artifact.Engine)
						v := manifest(old, p.Launch("chat", "unified", 1))
						v["metadata"].(object)["resourceVersion"] = "1"
						json.NewEncoder(w).Encode(v)
					} else {
						http.NotFound(w, r)
					}
				}
			})
			app := Agent{cluster: "east", control: control, k: kube{namespace: "workload", endpoint: api, apply: true, images: []string{i.Artifact.Image}}}
			if err := app.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			want := ""
			if mode == "valid" {
				want = "POST"
			} else if strings.HasPrefix(mode, "shrink") {
				want = "PATCH"
			}
			if strings.Join(writes, ",") != want {
				t.Fatal(mode, writes, "want", want)
			}
		})
	}
}
