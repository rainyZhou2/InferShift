package compute

import (
	"infershift/internal/fleet"
	"infershift/internal/model"
	"strings"
	"testing"
)

func TestDeviceConflictBlocksBothClusters(t *testing.T) {
	ctx := t.Context()
	s, now, v := setup(t)
	p := permit()
	p.Config.ID = "west"
	p.Config.Pool = "second"
	p.UID = "kube-west"
	p.Config.Source = "west-agent"
	obs := observer
	obs.Subject = p.Config.Source
	_, err := Authorize(ctx, s, op, p)
	check(t, err)
	_, err = Enroll(ctx, s, obs, Enrollment{Header: header(0), Cluster: p.Config.ID, UID: p.UID})
	check(t, err)
	_, err = s.Fleet().Report(ctx, obs.FleetActor(), fleet.Report{RequestID: model.NewID(), Version: 1, ID: p.Config.ID, Sample: fleet.Sample{At: *now, GPUs: 2, Healthy: true, Peers: []string{}}})
	check(t, err)
	_, err = s.Fleet().Command(ctx, op.FleetActor(), fleet.Command{Action: "ACTIVATE", RequestID: model.NewID(), Version: 1, Config: p.Config})
	check(t, err)
	v.Cluster = p.Config.ID
	v.UID = p.UID
	v.Header = header(2)
	v.Nodes[0].UID = "other-node"
	_, err = Observe(ctx, s, obs, v)
	check(t, err)
	for _, id := range []string{"east", "west"} {
		d := deploy("m-" + id)
		d.Spec.Cluster = id
		d.Spec.Parallel = 2
		_, err = Deploy(ctx, s, op, d)
		code(t, err, "device-conflict")
	}
	got, err := Summary(ctx, s, scope)
	check(t, err)
	if got.UsedGPUs != 0 {
		t.Fatal(got.UsedGPUs)
	}
}
func TestDrainingPrincipalDoesNotResetApproval(t *testing.T) {
	ctx := t.Context()
	s, now, v := setup(t)
	_, err := Publish(ctx, s, op, Publication{Header: header(0), Artifact: Artifact{Model: "chat", Version: "v2", Engine: "vllm", Image: "registry.local/chat@sha256:" + strings.Repeat("b", 64)}})
	check(t, err)
	_, err = Deploy(ctx, s, op, deploy("blue"))
	check(t, err)
	observe(t, s, now, v, 0)
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "blue", Action: "PROMOTE"})
	check(t, err)
	d := deploy("green")
	d.Spec.Version = "v2"
	_, err = Deploy(ctx, s, op, d)
	check(t, err)
	observe(t, s, now, v, 0)
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "green", Action: "PROMOTE"})
	code(t, err, "canary-evidence-required")
	_, err = Change(ctx, s, op, Mutation{Header: header(2), ID: "blue", Action: "DRAIN"})
	check(t, err)
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "green", Action: "PROMOTE"})
	code(t, err, "canary-evidence-required")
	observe(t, s, now, v, 0)
	_, err = Change(ctx, s, op, Mutation{Header: header(3), ID: "blue", Action: "RESTORE"})
	check(t, err)
	live, err := Live(ctx, s, scope)
	check(t, err)
	if len(live) != 1 || live[0].ID != "blue" {
		t.Fatal(live)
	}
}
func TestWeightedExpansionRetainsOnlyVerifiedCapacity(t *testing.T) {
	ctx := t.Context()
	s, now, v := setup(t)
	_, err := Deploy(ctx, s, op, deploy("main"))
	check(t, err)
	observe(t, s, now, v, 0)
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "main", Action: "PROMOTE"})
	check(t, err)
	_, err = Change(ctx, s, op, Mutation{Header: header(2), ID: "main", Action: "SCALE", Value: 2})
	check(t, err)
	live, err := Live(ctx, s, scope)
	check(t, err)
	if len(live) != 1 || live[0].GPUs != 1 || live[0].Ready != 1 || live[0].Revision != 3 {
		t.Fatal(live)
	}
	v.RequestID = model.NewID()
	*now++
	v.At = *now
	_, err = Observe(ctx, s, observer, v)
	check(t, err)
	live, err = Live(ctx, s, scope)
	check(t, err)
	if len(live) != 0 {
		t.Fatal("missing readback renewed previous evidence", live)
	}
	observe(t, s, now, v, 0)
	live, err = Live(ctx, s, scope)
	check(t, err)
	if len(live) != 1 || live[0].Ready != 2 {
		t.Fatal(live)
	}
}

func TestNodeRebuildCannotMoveReservedGPU(t *testing.T) {
	ctx := t.Context()
	s, now, v := setup(t)
	_, err := Deploy(ctx, s, op, deploy("main"))
	check(t, err)
	v.Nodes[0].UID = "rebuilt"
	observe(t, s, now, v, 0)
	_, err = Deploy(ctx, s, op, deploy("other"))
	code(t, err, "device-conflict")
}
func TestDeviceMigrationAfterDrainAndRetire(t *testing.T) {
	ctx := t.Context()
	s, now, v := setup(t)
	before := v
	before.Nodes = append([]Node(nil), v.Nodes...)
	for n, action := range []string{"DRAIN", "MAINTAIN", "RETIRE"} {
		*now++
		version := int64(2 + n)
		_, err := s.Fleet().Report(ctx, observer.FleetActor(), fleet.Report{ID: "east", RequestID: model.NewID(), Version: version, Sample: fleet.Sample{At: *now, GPUs: 2, Healthy: true, Drained: true, Peers: []string{}}})
		check(t, err)
		_, err = s.Fleet().Command(ctx, op.FleetActor(), fleet.Command{RequestID: model.NewID(), Action: action, Config: permit().Config, Version: version})
		check(t, err)
	}
	remote, obs := op, observer
	remote.Scope = "remote"
	obs.Scope = remote.Scope
	p := permit()
	p.UID = "kube-new"
	_, err := Authorize(ctx, s, remote, p)
	check(t, err)
	_, err = Enroll(ctx, s, obs, Enrollment{Header: header(0), Cluster: "east", UID: p.UID})
	check(t, err)
	*now++
	_, err = s.Fleet().Report(ctx, obs.FleetActor(), fleet.Report{ID: "east", RequestID: model.NewID(), Version: 1, Sample: fleet.Sample{At: *now, GPUs: 2, Healthy: true, Peers: []string{}}})
	check(t, err)
	_, err = s.Fleet().Command(ctx, remote.FleetActor(), fleet.Command{RequestID: model.NewID(), Action: "ACTIVATE", Config: p.Config, Version: 1})
	check(t, err)
	v.RequestID = model.NewID()
	v.UID = p.UID
	v.At = *now
	v.Nodes[0].DevicesAt = *now
	_, err = Observe(ctx, s, obs, v)
	check(t, err)
	dash, err := Summary(ctx, s, "t/remote/")
	check(t, err)
	if dash.Clusters[0].OwnerEpoch != 2 || dash.Clusters[0].DeviceConflict {
		t.Fatal(dash)
	}
	_, err = Observe(ctx, s, observer, before)
	code(t, err, "wrong-observer")
}

func TestArchivingDrainedPrincipalDoesNotPermitFreshPromotion(t *testing.T) {
	ctx := t.Context()
	s, now, v := setup(t)
	_, err := Deploy(ctx, s, op, deploy("blue"))
	check(t, err)
	observe(t, s, now, v, 0)
	for j, action := range []string{"PROMOTE", "DRAIN", "SCALE", "ARCHIVE"} {
		_, err = Change(ctx, s, op, Mutation{Header: header(int64(j + 1)), ID: "blue", Action: action})
		check(t, err)
		*now += 9
		observe(t, s, now, v, 0)
	}
	_, err = ArchiveModel(ctx, s, op, ModelArchive{Header: header(1), Model: "chat", ArtifactVersion: "v1"})
	code(t, err, "model-referenced")
	_, err = Deploy(ctx, s, op, deploy("green"))
	check(t, err)
	observe(t, s, now, v, 0)
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "green", Action: "PROMOTE"})
	code(t, err, "canary-evidence-required")
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "green", Action: "RESTORE"})
	check(t, err)
}

func TestRetiredDuplicateReporterCannotPermanentlyFreezeOwner(t *testing.T) {
	ctx := t.Context()
	s, now, v := setup(t)
	obs, operator := observer, op
	obs.Scope = "remote"
	operator.Scope = "remote"
	p := permit()
	p.UID = "remote-uid"
	_, err := Authorize(ctx, s, operator, p)
	check(t, err)
	_, err = Enroll(ctx, s, obs, Enrollment{Header: header(0), Cluster: "east", UID: p.UID})
	check(t, err)
	duplicate := v
	duplicate.Header = header(1)
	duplicate.UID = p.UID
	_, err = Observe(ctx, s, obs, duplicate)
	check(t, err)
	_, err = Deploy(ctx, s, op, deploy("held"))
	code(t, err, "device-conflict")
	_, err = s.Fleet().Command(ctx, operator.FleetActor(), fleet.Command{RequestID: model.NewID(), Config: p.Config, Action: "RETIRE", Version: 1})
	check(t, err)
	*now++
	v.Nodes[0].DevicesAt = *now
	observe(t, s, now, v, 0)
	_, err = Deploy(ctx, s, op, deploy("restored"))
	check(t, err)
}
