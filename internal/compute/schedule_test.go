package compute

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
)

type proposal struct {
	Digest     string
	Placements []struct {
		Spec                Spec
		Hosts               []string
		LargestAfterRelease int64
	}
}

func scheduleRequest(t *testing.T, s *control.Service, a control.Identity, jobs []map[string]any, digest string, status int) proposal {
	t.Helper()
	mux := http.NewServeMux()
	Register(mux, s)
	id := model.NewID()
	body := map[string]any{"RequestID": id, "Version": 0, "Jobs": jobs}
	path := "placements"
	if digest != "" {
		body["Digest"] = digest
		path = "schedules"
	}
	r := platform.With(httptest.NewRequest("POST", "/v1/compute/"+path, bytes.NewReader(model.Canonical(body))), a, false)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", id)
	r.Header.Set("If-Match", `"0"`)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	if w.Code != status {
		t.Fatalf("status %d want %d: %s", w.Code, status, w.Body.String())
	}
	var plan proposal
	if status == 200 {
		check(t, json.Unmarshal(w.Body.Bytes(), &plan))
	}
	return plan
}

func TestScheduleChoosesHeterogeneousHostsWithoutDoubleBooking(t *testing.T) {
	s, now, v := setup(t)
	n := &v.Nodes[0]
	n.Devices[1].SKU = "H100"
	observe(t, s, now, v, 0)
	_, err := Publish(t.Context(), s, op, Publication{Header: header(0), Artifact: Artifact{Model: "embed", Version: "v1", Engine: "vllm", Image: "repo/embed@" + model.Hash("embed")}})
	check(t, err)
	b := deploy("embed").Spec
	b.Model = "embed"
	jobs := []map[string]any{
		{"Spec": b, "Alternatives": []map[string]string{{"Cluster": "east", "SKU": "H100"}}},
		{"Spec": deploy("chat").Spec},
	}
	scheduleRequest(t, s, observer, jobs, "", 403)
	plan := scheduleRequest(t, s, op, jobs, "", 200)
	if len(plan.Placements) != 2 || plan.Placements[0].Spec.SKU != "A100" || plan.Placements[1].Spec.SKU != "H100" || len(plan.Placements[0].Hosts) != 1 {
		t.Fatal(plan)
	}
	if !model.Digest.MatchString(plan.Digest) || scheduleRequest(t, s, op, jobs, "", 200).Digest != plan.Digest {
		t.Fatal("unstable plan")
	}
	scheduleRequest(t, s, op, jobs, model.Hash("wrong"), 412)
	summary, err := Summary(t.Context(), s, scope)
	check(t, err)
	if summary.UsedGPUs != 0 {
		t.Fatal(summary)
	}
	scheduleRequest(t, s, op, jobs, plan.Digest, 200)
	summary, err = Summary(t.Context(), s, scope)
	check(t, err)
	if summary.UsedGPUs != 2 || len(summary.Clusters[0].Releases) != 2 {
		t.Fatal(summary)
	}
}

func TestMoveOnlyRetiresDrainedSourceAfterDestinationWarmup(t *testing.T) {
	s, now, v := setup(t)
	ctx := t.Context()
	p := permit()
	p.Config.ID, p.Config.Pool, p.UID = "west", "west-pool", "kube-west"
	_, err := Authorize(ctx, s, op, p)
	check(t, err)
	c, err := Enroll(ctx, s, observer, Enrollment{Header: header(0), Cluster: "west", UID: p.UID})
	check(t, err)
	_, err = s.Fleet().Report(ctx, observer.FleetActor(), fleet.Report{RequestID: model.NewID(), ID: "west", Version: c.Version, Sample: fleet.Sample{At: *now, GPUs: 1, Healthy: true, Peers: []string{}}})
	check(t, err)
	_, err = s.Fleet().Command(ctx, op.FleetActor(), fleet.Command{RequestID: model.NewID(), Action: "ACTIVATE", Version: c.Version, Config: p.Config})
	check(t, err)
	west := Inventory{Header: header(2), UID: p.UID, Cluster: "west", At: *now, Nodes: []Node{{Name: "west-node", UID: "west-node", DevicesAt: *now, Ready: true, GPUs: 1, Devices: []Device{{UUID: "GPU-west", SKU: "A100", MemoryMiB: 80000, Healthy: true}}}}}
	_, err = Observe(ctx, s, observer, west)
	check(t, err)
	_, err = Deploy(ctx, s, op, deploy("source"))
	check(t, err)
	observe(t, s, now, v, 0)
	target := deploy("copy").Spec
	target.Cluster = "west"
	jobs := []map[string]any{{"Spec": target, "Source": "source", "SourceVersion": 1}}
	plan := scheduleRequest(t, s, op, jobs, "", 200)
	scheduleRequest(t, s, op, jobs, plan.Digest, 200)
	complete := func(version int64) error {
		_, err := Change(ctx, s, op, Mutation{Header: header(1), Action: "COMPLETE_MOVE", ID: "source", Peer: "copy", PeerVersion: version})
		return err
	}
	code(t, complete(1), "destination-unavailable")
	refresh := func() {
		*now++
		west.At = *now
		west.RequestID = model.NewID()
		work, err := Work(ctx, s, observer, "west")
		check(t, err)
		intent := work.Intents[0]
		west.Readbacks = []Readback{{ID: "copy", Generation: 1, Digest: intent.Digest(), Actual: 1, Ready: 1, Warm: true, Measured: true}}
		_, err = Observe(ctx, s, observer, west)
		check(t, err)
	}
	refresh()
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "copy", Action: "PROMOTE"})
	check(t, err)
	code(t, complete(2), "destination-unavailable")
	*now += 30
	refresh()
	observe(t, s, now, v, 1)
	code(t, complete(2), "drain-unconfirmed")
	observe(t, s, now, v, 0)
	check(t, complete(2))
	summary, err := Summary(ctx, s, scope)
	check(t, err)
	if summary.UsedGPUs != 2 {
		t.Fatal("premature source release")
	}
	observe(t, s, now, v, 0)
	summary, err = Summary(ctx, s, scope)
	check(t, err)
	if summary.UsedGPUs != 1 {
		t.Fatal("source reservation retained after readback")
	}
}

func TestPriorityDoesNotStrandConstrainedBatchMember(t *testing.T) {
	s, now, v := setup(t)
	v.Nodes[0].Devices[1].SKU = "H100"
	observe(t, s, now, v, 0)
	jobs := []map[string]any{
		{"Spec": deploy("flex").Spec, "Priority": 10, "Alternatives": []Choice{{Cluster: "east", SKU: "H100"}}},
		{"Spec": deploy("fixed").Spec},
	}
	p := scheduleRequest(t, s, op, jobs, "", 200)
	if len(p.Placements) != 2 || p.Placements[0].Spec.SKU != "H100" || p.Placements[1].Spec.SKU != "A100" {
		t.Fatal(p)
	}
	scheduleRequest(t, s, op, jobs, p.Digest, 200)
}

func TestCompactRequiresBetterSpaceAndObservedSource(t *testing.T) {
	s, now, v := setup(t)
	ctx := t.Context()
	*now++
	_, err := s.Fleet().Report(ctx, observer.FleetActor(), fleet.Report{RequestID: model.NewID(), Version: 2, ID: "east", Sample: fleet.Sample{At: *now, GPUs: 3, Healthy: true, Peers: []string{}}})
	check(t, err)
	v.Nodes = append(v.Nodes, Node{Name: "small", UID: "node2", Ready: true, GPUs: 1, DevicesAt: *now, Devices: []Device{{UUID: "GPU-3", SKU: "A100", MemoryMiB: 80000, Healthy: true}}})
	observe(t, s, now, v, 0)
	_, err = Deploy(ctx, s, op, deploy("source"))
	check(t, err)
	observe(t, s, now, v, 0)
	jobs := []map[string]any{{"Spec": deploy("packed").Spec, "Compact": true, "Source": "source", "SourceVersion": 1}}
	scheduleRequest(t, s, op, jobs, "", 409)
	p, err := Work(ctx, s, observer, "east")
	check(t, err)
	read := func(name string) {
		*now++
		v.At = *now
		v.RequestID = model.NewID()
		v.Readbacks = []Readback{{ID: "source", Generation: 1, Digest: p.Intents[0].Digest(), Actual: 1, Ready: 1, Warm: true, Measured: true, PodHosts: map[string]int64{name: 1}}}
		_, err := Observe(ctx, s, observer, v)
		check(t, err)
	}
	read("small")
	scheduleRequest(t, s, op, jobs, "", 409)
	read("host")
	plan := scheduleRequest(t, s, op, jobs, "", 200)
	if len(plan.Placements) != 1 || plan.Placements[0].Hosts[0] != "small" || plan.Placements[0].LargestAfterRelease != 2 {
		t.Fatal(plan)
	}
	scheduleRequest(t, s, op, jobs, plan.Digest, 200)
	view, err := Summary(ctx, s, scope)
	check(t, err)
	if view.UsedGPUs != 2 {
		t.Fatal("source prematurely released")
	}
}
