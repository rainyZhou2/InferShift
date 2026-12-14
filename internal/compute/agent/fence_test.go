package agent

import (
	"encoding/json"
	"infershift/internal/compute"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/testutil"
	"infershift/internal/transport"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestDrainFencesStaleAgent(t *testing.T) {
	ctx := t.Context()
	start := time.Now().Unix() - 3
	s := &control.Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(start, 0) }}
	obs := control.Identity{Tenant: "org", Scope: "team", Subject: "trusted", Role: "observer"}
	op := control.Identity{Tenant: "org", Scope: "team", Subject: "admin", Role: "operator"}
	h := func(v int64) compute.Header { return compute.Header{RequestID: model.NewID(), Version: v} }
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	p := compute.Permit{Header: h(0), Config: fleet.Config{ID: "east", Name: "East", Region: "cn", Pool: "pool", Source: obs.Subject, Engine: "vllm"}, Rules: fleet.Thresholds{Util: 90, KV: 90, TTFT: 500, TPOT: 80}, UID: "kube-east"}
	_, err := compute.Authorize(ctx, s, op, p)
	check(err)
	_, err = compute.Enroll(ctx, s, obs, compute.Enrollment{Header: h(0), Cluster: "east", UID: p.UID})
	check(err)
	sample := fleet.Sample{At: start, Healthy: true, GPUs: 1, Peers: []string{}, TTFT: 50, TPOT: 10}
	_, err = s.Fleet().Report(ctx, obs.FleetActor(), fleet.Report{RequestID: model.NewID(), Version: 1, ID: "east", Sample: sample})
	check(err)
	_, err = s.Fleet().Command(ctx, op.FleetActor(), fleet.Command{RequestID: model.NewID(), Action: "ACTIVATE", Config: p.Config, Version: 1})
	check(err)
	dev := compute.Device{UUID: "gpu-1", SKU: "A100", Healthy: true, MemoryMiB: 40000, NVLink: []string{}}
	v := compute.Inventory{Header: h(2), UID: p.UID, Cluster: "east", At: start, Nodes: []compute.Node{{UID: "n1", Name: "gpu", Ready: true, GPUs: 1, DevicesAt: start, Devices: []compute.Device{dev}}}}
	_, err = compute.Observe(ctx, s, obs, v)
	check(err)
	image := "registry.local/chat@sha256:" + strings.Repeat("a", 64)
	_, err = compute.Publish(ctx, s, op, compute.Publication{Header: h(0), Artifact: compute.Artifact{Model: "chat", Version: "v1", Engine: "vllm", Image: image}})
	check(err)
	_, err = compute.Deploy(ctx, s, op, compute.Deployment{Header: h(0), ClusterGeneration: 2, Spec: compute.Spec{ID: "chat", Cluster: "east", Model: "chat", Version: "v1", SKU: "A100", Stage: "unified", Replicas: 1, Parallel: 1}})
	check(err)
	s.Now = time.Now
	mux := http.NewServeMux()
	compute.Register(mux, s)
	mux.HandleFunc("POST /v1/telemetry", func(w http.ResponseWriter, r *http.Request) {
		var q fleet.Report
		check(transport.Body(w, r, &q))
		_, err := s.Fleet().Report(ctx, obs.FleetActor(), q)
		check(err)
		result, err := s.Fleet().Command(ctx, op.FleetActor(), fleet.Command{RequestID: model.NewID(), Action: "DRAIN", Config: p.Config, Version: 2})
		check(err)
		t.Logf("telemetry accepted, then command committed: %+v", result)
		transport.JSON(w, 200, true)
	})
	controller := local(func(w http.ResponseWriter, r *http.Request) { mux.ServeHTTP(w, platform.With(r, obs, false)) })
	posted := false
	api := local(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			var d deployment
			if err := json.NewDecoder(r.Body).Decode(&d); err != nil {
				t.Error(err)
				return
			}
			current, err := compute.Work(ctx, s, obs, "east")
			if err != nil {
				t.Error(err)
				return
			}
			posted = current.State == "DRAINING" && d.Spec.Replicas != nil && *d.Spec.Replicas == 1
			t.Logf("Kubernetes stub received %s %s replicas=%d while fleet state=%s, generation=%d", r.Method, r.URL.Path, *d.Spec.Replicas, current.State, current.Generation)
			json.NewEncoder(w).Encode(d)
			return
		}
		switch r.URL.Path {
		case "/api/v1/namespaces/kube-system":
			w.Write([]byte(`{"metadata":{"uid":"kube-east"}}`))
		case "/api/v1/nodes":
			d := deviceReport{At: start, Devices: []compute.Device{dev}}
			json.NewEncoder(w).Encode(object{"items": []object{{"metadata": object{"uid": "n1", "name": "gpu", "labels": object{"nvidia.com/gpu.product": "A100"}, "annotations": object{"infershift.io/devices": string(model.Canonical(d))}}, "status": object{"allocatable": object{"nvidia.com/gpu": "1"}, "conditions": []condition{{Type: "Ready", Status: "True"}}}}}})
		case "/api/v1/namespaces/workload/configmaps/infershift-telemetry":
			sample.At = start + 1
			json.NewEncoder(w).Encode(object{"data": object{"sample.json": string(model.Canonical(sample))}})
		default:
			http.NotFound(w, r)
		}
	})
	a := Agent{cluster: "east", control: controller, k: kube{namespace: "workload", endpoint: api, apply: true, images: []string{image}}}
	err = a.Sync(ctx)
	if posted || err == nil {
		t.Fatalf("stale write sent=%t sync error=%v", posted, err)
	}
}

func TestAgentSettlesUnknownGrowthWithResourceVersionFence(t *testing.T) {
	initial := compute.Intent{Spec: compute.Spec{ID: "main", Cluster: "east", Model: "chat", Stage: "unified", SKU: "A100", Parallel: 1, Replicas: 1}, Artifact: compute.Artifact{Engine: "vllm", Image: "repo/model@sha256:" + strings.Repeat("a", 64)}, Generation: 1, Pool: "pool"}
	var record compute.Growth
	settled := false
	controller := local(func(w http.ResponseWriter, r *http.Request) {
		var q compute.Growth
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
			t.Error(err)
		}
		state := "ARMED"
		if q.Ticket != "" {
			if q.ReadVersion != "43" || q.Ticket != record.RequestID {
				t.Error(q)
			}
			settled = true
			state = "RESOLVED"
		} else {
			record = q
		}
		json.NewEncoder(w).Encode(compute.Result{ID: q.ID, State: state, Version: q.Version})
	})
	var obj object
	api := local(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "POST":
			var d deployment
			if err := json.NewDecoder(r.Body).Decode(&obj); err != nil {
				t.Error(err)
			}
			json.Unmarshal(model.Canonical(obj), &d)
			if d.Spec.Replicas == nil || *d.Spec.Replicas != 0 {
				t.Fatal("positive create", d)
			}
			m := obj["metadata"].(map[string]any)
			m["resourceVersion"] = "42"
			m["uid"] = "object"
		case "PATCH":
			var d deployment
			if err := json.NewDecoder(r.Body).Decode(&d); err != nil {
				t.Error(err)
			}
			if d.Metadata.ResourceVersion != "42" || record.ResourceVersion != "42" {
				t.Fatal("missing compare-and-set", d, record)
			}
			if d.Spec.Replicas != nil {
				if *d.Spec.Replicas != 1 || d.Metadata.Annotations["infershift.io/ticket"] != record.RequestID {
					t.Fatal(d)
				}
				w.WriteHeader(504)
				return
			}
			obj["metadata"].(map[string]any)["resourceVersion"] = "43"
		case "GET":
			if obj == nil {
				http.NotFound(w, r)
				return
			}
		}
		json.NewEncoder(w).Encode(obj)
	})
	k := kube{endpoint: api, namespace: "ns", apply: true, images: []string{initial.Artifact.Image}, expansionUntil: 1 << 50, control: controller, plan: compute.Assignment{UID: "uid", Generation: 2, DeviceHash: model.Hash("hardware")}}
	if _, err := k.ensure(t.Context(), initial); err == nil || record.RequestID == "" || settled {
		t.Fatal(err, record)
	}
	k.plan.Pending = map[string]compute.Growth{"main": record}
	k.expansionUntil = 0
	if _, err := k.ensure(t.Context(), initial); err == nil || !settled {
		t.Fatal(err, settled)
	}
}
