package agent

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/netip"
	"strings"
	"testing"

	"infershift/internal/compute"
	"infershift/internal/compute/engine"
	"infershift/internal/model"
)

func TestGroupChecksWorkersBeforePublishingOneLogicalReplica(t *testing.T) {
	for _, mode := range []string{"ready", "tag-alias", "wrong-pod-spec", "anti-affinity-drift", "same-host", "lost-worker", "wrong-tokenizer", "wrong-rank", "wrong-image", "verifier-failed"} {
		t.Run(mode, func(t *testing.T) {
			a := compute.Artifact{Model: "chat", Version: "v2", Engine: "sglang", Image: "repo/model@" + model.Hash("image"), RuntimeVersion: "1.2.3", WeightsDigest: model.Hash("weights"), TokenizerDigest: model.Hash("tokenizer")}
			i := compute.Intent{Spec: compute.Spec{ID: "group", Cluster: "east", Model: "chat", Version: "v2", Stage: "unified", SKU: "A100", Parallel: 4, NodesPerReplica: 2, Replicas: 1}, Artifact: a, Generation: 1, Pool: "pool"}
			site := &engine.Site{Schema: 1, Apply: true, Images: []string{a.Image}, Runtimes: []engine.Runtime{{Engine: a.Engine, Image: a.Image, Version: a.RuntimeVersion, Stages: []string{"unified"}, WeightsDigest: a.WeightsDigest, TokenizerDigest: a.TokenizerDigest, MaxNodes: 2}}}
			name := compute.ServiceName(i.Spec.ID)
			p, _ := engine.Lookup(a.Engine)
			obj := manifest(i, launch(i, p))
			spec := obj["spec"].(object)
			if obj["kind"] != "StatefulSet" || spec["replicas"] != int64(2) || spec["serviceName"] != name+"-peers" {
				t.Fatal(obj)
			}
			podSpec := spec["template"].(object)["spec"].(object)
			if podSpec["initContainers"] == nil || podSpec["affinity"] == nil || !strings.Contains(string(model.Canonical(podSpec)), `"nvidia.com/gpu":"2"`) {
				t.Fatal(podSpec)
			}
			if mode == "anti-affinity-drift" {
				delete(podSpec, "affinity")
			}
			obj["metadata"].(object)["generation"] = 1
			obj["metadata"].(object)["uid"] = "stable"
			obj["status"] = object{"observedGeneration": 1, "replicas": 2, "readyReplicas": 2, "updatedReplicas": 2, "availableReplicas": 2}
			api := local(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" {
					t.Error(r.Method)
				}
				switch {
				case strings.Contains(r.URL.Path, "/statefulsets/"):
					json.NewEncoder(w).Encode(obj)
				case strings.Contains(r.URL.Path, "/services/"):
					json.NewEncoder(w).Encode(serviceManifest(i, strings.HasSuffix(r.URL.Path, "-peers")))
				case strings.HasSuffix(r.URL.Path, "/pods"):
					var pods []object
					for j := range 2 {
						if j == 1 && mode == "lost-worker" {
							continue
						}
						host := fmt.Sprintf("node%d", j)
						if mode == "same-host" {
							host = "node0"
						}
						image := a.Image
						if mode == "wrong-image" {
							image = "repo/model@" + model.Hash("another")
						}
						exit := 0
						if mode == "verifier-failed" {
							exit = 1
						}
						reported, requested := a.Image, a.Image
						if mode == "tag-alias" {
							reported = "repo/model:local"
						}
						if mode == "wrong-pod-spec" {
							requested = "repo/model:latest"
						}
						verifier := []object{{"name": "verify-artifact", "image": reported, "imageID": image, "state": object{"terminated": object{"exitCode": exit}}}}
						pods = append(pods, object{"metadata": object{"name": fmt.Sprintf("%s-%d", name, j), "labels": labels(i), "ownerReferences": []object{{"uid": "stable", "controller": true}}}, "spec": object{"nodeName": host, "initContainers": podSpec["initContainers"], "containers": []object{{"image": requested, "resources": object{"limits": object{"nvidia.com/gpu": "2"}}}}}, "status": object{"initContainerStatuses": verifier, "podIP": fmt.Sprintf("10.0.0.%d", j+1), "conditions": []condition{{"Ready", "True"}}, "containerStatuses": []object{{"image": reported, "imageID": image, "ready": true}}}})
					}
					json.NewEncoder(w).Encode(object{"items": pods})
				default:
					t.Error(r.URL)
				}
			})
			server := local(func(w http.ResponseWriter, r *http.Request) {
				worker := r.URL.Hostname() == "10.0.0.2"
				if r.URL.Path == "/infershift/v1/runtime" {
					report := engine.RuntimeReport{Model: "chat", ModelVersion: "v2", Stage: "unified", Image: a.Image, Engine: a.Engine, Version: a.RuntimeVersion, Nodes: 2, WeightsDigest: a.WeightsDigest, TokenizerDigest: a.TokenizerDigest}
					if worker {
						if mode != "wrong-rank" {
							report.Rank = 1
						}
						if mode == "wrong-tokenizer" {
							report.TokenizerDigest = model.Hash("another")
						}
					}
					json.NewEncoder(w).Encode(report)
					return
				}
				if worker {
					t.Error("inference sent to worker")
				}
				if r.URL.Path == "/metrics" {
					w.Write([]byte("sglang:num_queue_reqs 1\nsglang:num_running_reqs 2\n"))
					return
				}
				w.Write([]byte(`{"model":"chat","choices":[{"text":"x"}],"usage":{"completion_tokens":1}}`))
			})
			k := kube{site: site, endpoint: api, namespace: "ns", apply: true, images: site.Images, pods: server.client, networks: []netip.Prefix{netip.MustParsePrefix("10.0.0.0/16")}}
			got := k.readback(t.Context(), i)
			if mode == "ready" || mode == "tag-alias" {
				if got.PodHosts["node0"] != 1 || got.PodHosts["node1"] != 1 {
					t.Fatal("missing placement evidence", got.PodHosts)
				}
				if !got.Warm || !got.Measured || got.Ready != 1 || got.VerifiedRanks != 2 || got.Active != 2 || got.TokenizerDigest != a.TokenizerDigest {
					t.Fatal(got)
				}
			} else if got.Warm || got.Measured || got.Issue == "" {
				t.Fatal(got)
			}
		})
	}
}
