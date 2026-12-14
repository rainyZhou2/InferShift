package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"infershift/internal/compute"
	"infershift/internal/compute/engine"
)

func TestSlowDeploymentsCannotStarveHealthyReadbackOrReport(t *testing.T) {
	intents := make([]compute.Intent, 5)
	for index := range intents {
		intents[index] = compute.Intent{Spec: compute.Spec{ID: fmt.Sprintf("r-%d", index), Model: "chat", Stage: "unified", Parallel: 1, SKU: "a100"}, Artifact: compute.Artifact{Engine: "vllm", Image: "repo/chat@sha256:" + strings.Repeat("a", 64)}, Generation: 2, Pool: "pool"}
	}
	healthy := intents[4]
	p, _ := engine.Lookup("vllm")
	obj := manifest(healthy, p.Launch("chat", "unified", 1))
	obj["metadata"].(object)["generation"] = 1
	obj["status"] = object{"observedGeneration": 1}
	api := local(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/pods") {
			w.Write([]byte(`{"items":[]}`))
			return
		}
		if strings.HasSuffix(r.URL.Path, compute.ServiceName(healthy.Spec.ID)) {
			json.NewEncoder(w).Encode(obj)
			return
		}
		<-r.Context().Done()
		w.WriteHeader(504)
	})
	k := kube{endpoint: api, namespace: "inference", apply: true, images: []string{healthy.Artifact.Image}}
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	backs := k.readbacks(ctx, intents)
	if ctx.Err() != nil || len(backs) != 5 || !backs[4].Measured || backs[4].Issue != "" {
		t.Fatal(ctx.Err(), backs)
	}
	for _, b := range backs[:4] {
		if b.Measured || b.Issue == "" || b.Generation != 2 {
			t.Fatal("slow deployment reported healthy or missing", b)
		}
	}
}

func TestPodProbesAreBoundedAndConcurrent(t *testing.T) {
	var mu sync.Mutex
	var active, peak int
	barrier := make(chan struct{})
	var once sync.Once
	server := local(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			w.Write([]byte("vllm:num_requests_waiting 3\nvllm:num_requests_running 1\n"))
			return
		}
		mu.Lock()
		active++
		peak = max(peak, active)
		if active >= 2 {
			once.Do(func() { close(barrier) })
		}
		mu.Unlock()
		select {
		case <-barrier:
		case <-r.Context().Done():
			w.WriteHeader(504)
			return
		}
		mu.Lock()
		active--
		mu.Unlock()
		w.Write([]byte(`{"model":"chat","choices":[{"text":"x"}],"usage":{"completion_tokens":1}}`))
	})
	i := compute.Intent{Spec: compute.Spec{ID: "east", Model: "chat", Stage: "unified", Parallel: 1, Replicas: 16, SKU: "a100"}, Artifact: compute.Artifact{Engine: "vllm", Image: "repo/chat@sha256:" + strings.Repeat("a", 64)}, Generation: 1, Pool: "pool"}
	p, _ := engine.Lookup("vllm")
	obj := manifest(i, p.Launch("chat", "unified", 1))
	obj["metadata"].(object)["generation"] = 1
	obj["status"] = object{"observedGeneration": 1, "replicas": 16, "readyReplicas": 16, "updatedReplicas": 16, "availableReplicas": 16}
	api := local(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/pods"):
			var pods []object
			for j := range 16 {
				pods = append(pods, object{"metadata": object{"labels": labels(i)}, "spec": obj["spec"].(object)["template"].(object)["spec"], "status": object{"podIP": fmt.Sprintf("10.0.0.%d", j+1), "conditions": []condition{{Type: "Ready", Status: "True"}}, "containerStatuses": []object{{"image": i.Artifact.Image, "imageID": i.Artifact.Image, "ready": true}}}})
			}
			json.NewEncoder(w).Encode(object{"items": pods})
		case strings.Contains(r.URL.Path, "/services/"):
			json.NewEncoder(w).Encode(object{"metadata": object{"labels": labels(i)}, "spec": object{"type": "ClusterIP", "selector": labels(i), "ports": []object{{"port": 8000, "targetPort": 8000}}}})
		default:
			json.NewEncoder(w).Encode(obj)
		}
	})
	k := kube{endpoint: api, namespace: "inference", apply: true, images: []string{i.Artifact.Image}, pods: server.client, networks: []netip.Prefix{netip.MustParsePrefix("10.0.0.0/16")}}
	ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
	defer cancel()
	got := k.readback(ctx, i)
	if got.Issue != "" || !got.Warm || got.Active != 16 || got.Queue != 48 || peak < 2 || peak > 4 {
		t.Fatal(got, peak)
	}
}

func TestRuntimeContractVerifiedBeforeWarmup(t *testing.T) {
	for _, mode := range []string{"valid", "wrong-version", "missing-field", "unsupported"} {
		t.Run(mode, func(t *testing.T) {
			i := compute.Intent{Spec: compute.Spec{Model: "chat", Version: "v1", Stage: "prefill"}, Artifact: compute.Artifact{Engine: "custom", Image: "repo/model@sha256:" + strings.Repeat("a", 64)}}
			site := engine.Site{Schema: 1, Apply: true, Runtimes: []engine.Runtime{{Engine: "custom", Version: "1.0", Image: i.Artifact.Image, Stages: []string{"prefill"}, Handoff: true}}}
			if mode == "unsupported" {
				site.Runtimes = nil
			}
			ep := local(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/infershift/v1/runtime" {
					if mode == "missing-field" {
						w.Write([]byte(`{"Engine":"custom"}`))
						return
					}
					version := "1.0"
					if mode == "wrong-version" {
						version = "2.0"
					}
					json.NewEncoder(w).Encode(engine.RuntimeReport{Engine: "custom", Version: version, Image: i.Artifact.Image, Model: "chat", ModelVersion: "v1", Stage: "prefill", Handoff: true})
					return
				}
				if mode != "valid" {
					t.Error("unverified runtime probed", r.URL)
				}
				if r.URL.Path == "/metrics" {
					w.Write([]byte("infershift_requests_waiting 1\ninfershift_requests_running 2\n"))
					return
				}
				w.Write([]byte(`{"model":"chat","choices":[{"text":"x"}],"usage":{"completion_tokens":1}}`))
			})
			_, _, err := probeRuntime(t.Context(), ep, i, &site)
			if (mode == "valid") != (err == nil) {
				t.Fatal(err)
			}
		})
	}
}
