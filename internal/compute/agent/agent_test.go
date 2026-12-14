package agent

import (
	"encoding/json"
	"infershift/internal/compute"
	"infershift/internal/compute/engine"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestInventoryPaginated(t *testing.T) {
	srv := local(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/nodes" || r.URL.Query().Get("labelSelector") != "infershift.io/pool=pool" {
			t.Error(r.URL)
		}
		if r.URL.Query().Get("continue") == "after" {
			w.Write([]byte(`{"items":[]}`))
			return
		}
		w.Write([]byte(`{"metadata":{"continue":"after"},"items":[{"metadata":{"name":"gpu","uid":"x","labels":{"topology.kubernetes.io/zone":"az1"}},"status":{"allocatable":{"nvidia.com/gpu":"8"},"conditions":[{"type":"Ready","status":"True"}]}}]}`))
	})
	k := kube{endpoint: srv}
	n, err := k.nodes(t.Context(), "pool", 100)
	if err != nil || len(n) != 1 || !n[0].Ready || n[0].Zone != "az1" || n[0].GPUs != 8 || len(n[0].Devices) != 0 {
		t.Fatal(n, err)
	}
}
func TestReadOnlyAndFence(t *testing.T) {
	i := compute.Intent{Spec: compute.Spec{ID: "chat", Cluster: "east", Model: "chat", SKU: "A100", Parallel: 2, Replicas: 1, Stage: "unified"}, Artifact: compute.Artifact{Engine: "vllm", Image: "registry/chat@sha256:" + strings.Repeat("a", 64)}, Generation: 1, Pool: "pool"}
	var obj map[string]any
	srv := local(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			if obj == nil {
				http.NotFound(w, r)
				return
			}
			json.NewEncoder(w).Encode(obj)
			return
		}
		if r.Method != "POST" || obj != nil {
			t.Error("unexpected write", r.Method)
		}
		json.NewDecoder(r.Body).Decode(&obj)
		json.NewEncoder(w).Encode(obj)
	})
	k := kube{endpoint: srv, namespace: "default"}
	if _, err := k.ensure(t.Context(), i); err == nil || obj != nil {
		t.Fatal("read-only write")
	}
	k.apply = true
	k.expansionUntil = 1 << 50
	k.images = []string{i.Artifact.Image}
	if _, err := k.ensure(t.Context(), i); err == nil {
		t.Fatal("missing object UID and resource version enabled expansion")
	}
	if obj == nil {
		t.Fatal("no deployment")
	}
	i.Generation = 0
	if _, err := k.ensure(t.Context(), i); err == nil {
		t.Fatal("stale accepted")
	}
	i.Generation = 1
	i.Spec.Replicas = 4
	if _, err := k.ensure(t.Context(), i); err == nil {
		t.Fatal("changed payload accepted")
	}
}

func TestProbeRequiresRealCompletionAndMetrics(t *testing.T) {
	bad := false
	server := local(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("credentials sent to pod")
		}
		switch r.URL.Path {
		case "/v1/completions":
			if bad {
				w.Write([]byte(`{"choices":[]}`))
				return
			}
			w.Write([]byte(`{"model":"chat","choices":[{"text":"x"}],"usage":{"completion_tokens":1}}`))
		case "/metrics":
			w.Write([]byte("vllm:num_requests_waiting{model_name=\"chat\"} 5\nvllm:num_requests_running 2\n"))
		default:
			http.NotFound(w, r)
		}
	})
	ep := server
	i := compute.Intent{Spec: compute.Spec{Model: "chat"}, Artifact: compute.Artifact{Engine: "vllm"}}
	q, r, err := probe(t.Context(), ep, i)
	if err != nil || q != 5 || r != 2 {
		t.Fatal(q, r, err)
	}
	bad = true
	if _, _, err := probe(t.Context(), ep, i); err == nil {
		t.Fatal("accepted failed warmup")
	}
}

func TestAgentConfig(t *testing.T) {
	for _, url := range []string{"http://control", "https://token@control", "https://control?x=1"} {
		if _, err := New(Config{ControlURL: url, Cluster: "cluster", Namespace: "ns"}); err == nil {
			t.Fatal(url)
		}
	}
}

type roundTrip func(http.ResponseWriter, *http.Request)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) {
	recorder := httptest.NewRecorder()
	f(recorder, r)
	return recorder.Result(), nil
}
func local(f roundTrip) endpoint {
	return endpoint{base: "https://local.invalid", client: &http.Client{Transport: f}}
}

func TestApplyVerifiesPriorDigestAndDrift(t *testing.T) {
	i := compute.Intent{Spec: compute.Spec{ID: "chat", Cluster: "east", Model: "chat", SKU: "A100", Parallel: 2, Replicas: 1, Stage: "unified"}, Artifact: compute.Artifact{Engine: "vllm", Image: "registry/chat@sha256:" + strings.Repeat("a", 64)}, Generation: 1, Pool: "pool"}
	obj := manifest(i, engine.Process{Command: []string{"vllm"}, Args: []string{"serve", "/models", "--tensor-parallel-size", "2", "--served-model-name", "chat", "--host", "0.0.0.0", "--port", "8000"}})
	obj["metadata"].(object)["resourceVersion"] = "2"
	srv := local(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Errorf("drift changed %s", r.Method)
		}
		json.NewEncoder(w).Encode(obj)
	})
	k := kube{endpoint: srv, apply: true, images: []string{i.Artifact.Image}}
	if _, err := k.ensure(t.Context(), i); err == nil {
		t.Fatal("environment drift ignored")
	}
}
