package agent

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"infershift/internal/compute"
	"infershift/internal/compute/engine"
)

func TestCancellationInstallsDurableZeroReplicaFence(t *testing.T) {
	for _, mode := range []string{"absent", "not-ready", "unknown", "pods-remain", "lost-ack", "generation-gap", "drift"} {
		t.Run(mode, func(t *testing.T) {
			initial := compute.Intent{Spec: compute.Spec{ID: "chat", Cluster: "east", Model: "chat", SKU: "A100", Parallel: 1, Replicas: 1, Stage: "unified"}, Artifact: compute.Artifact{Engine: "vllm", Image: "registry/chat@sha256:" + strings.Repeat("a", 64)}, Generation: 1, Pool: "pool"}
			cancel := initial
			cancel.Spec.Replicas = 0
			cancel.Generation = 2
			cancel.Cancel = true
			if mode == "generation-gap" {
				cancel.Generation = 3
			}
			p, _ := engine.Lookup(initial.Artifact.Engine)
			obj := manifest(initial, p.Launch("chat", "unified", 1))
			obj["metadata"].(object)["resourceVersion"] = "42"
			if mode == "absent" {
				obj = nil
			}
			if mode == "drift" {
				obj["metadata"].(object)["labels"] = map[string]string{owner: "other"}
			}
			writes := 0
			api := local(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/pods") {
					if mode == "pods-remain" {
						w.Write([]byte(`{"items":[{}]}`))
					} else {
						w.Write([]byte(`{"items":[]}`))
					}
					return
				}
				if !strings.Contains(r.URL.Path, "/deployments") {
					t.Errorf("unexpected resource %s", r.URL)
					http.NotFound(w, r)
					return
				}
				if mode == "unknown" {
					w.WriteHeader(503)
					return
				}
				switch r.Method {
				case "GET":
					if obj == nil {
						http.NotFound(w, r)
						return
					}
					json.NewEncoder(w).Encode(obj)
					return
				case "POST", "PATCH":
					writes++
					var change struct {
						Metadata meta
						Spec     struct{ Replicas *int64 }
					}
					if err := json.NewDecoder(r.Body).Decode(&change); err != nil || change.Spec.Replicas == nil || *change.Spec.Replicas != 0 || change.Metadata.Annotations[digest] != cancel.Digest() || (r.Method == "PATCH" && change.Metadata.ResourceVersion != "42") || (r.Method == "POST") != (obj == nil) {
						t.Errorf("unexpected %s %+v err=%v", r.Method, change, err)
						w.WriteHeader(409)
						return
					}
					obj = manifest(cancel, p.Launch("chat", "unified", 1))
					obj["metadata"].(object)["annotations"] = change.Metadata.Annotations
					obj["metadata"].(object)["generation"] = 2
					obj["metadata"].(object)["resourceVersion"] = "43"
					obj["status"] = object{"observedGeneration": 2}
					if mode == "lost-ack" {
						w.WriteHeader(504)
						return
					}
					json.NewEncoder(w).Encode(obj)
				default:
					t.Errorf("unexpected mutation %s", r.Method)
				}
			})
			k := kube{endpoint: api, namespace: "ns", apply: true, images: []string{initial.Artifact.Image}}
			got := k.readback(t.Context(), cancel)
			if mode == "lost-ack" {
				if got.Issue == "" || got.Measured {
					t.Fatal("uncertain write released", got)
				}
				got = k.readback(t.Context(), cancel)
			}
			if mode == "unknown" || mode == "drift" || mode == "pods-remain" {
				if got.Issue == "" || got.Measured || (mode != "pods-remain" && writes != 0) {
					t.Fatal(mode, got, writes)
				}
				return
			}
			status := "STOPPED"
			if mode == "absent" {
				status = "ABSENT"
			}
			if got.Issue != "" || !got.Measured || got.Cleanup != status || got.Actual != 0 || got.Generation != cancel.Generation {
				t.Fatal(got)
			}
			k.expansionUntil = 1 << 50
			if _, err := k.ensure(t.Context(), initial); err == nil || writes != 1 {
				t.Fatal("stale generation accepted", err, writes)
			}
		})
	}
}
