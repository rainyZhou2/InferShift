package compute

import (
	"testing"

	"infershift/internal/compute/engine"
	"infershift/internal/model"
)

func TestDistributedReleaseRequiresCompleteBoundGroup(t *testing.T) {
	s, now, v := setup(t)
	ctx := t.Context()
	a := Artifact{Model: "chat", Version: "v2", Engine: "sglang", Image: "repo/model@" + model.Hash("image"), RuntimeVersion: "1.2.3", WeightsDigest: model.Hash("weights"), TokenizerDigest: model.Hash("tokenizer")}
	_, err := Publish(ctx, s, op, Publication{Header: header(0), Artifact: a})
	check(t, err)
	d := deploy("group")
	d.Spec.Version = "v2"
	d.Spec.Parallel = 2
	d.Spec.NodesPerReplica = 2
	_, err = Deploy(ctx, s, op, d)
	code(t, err, "site-capability-required")
	v.Site = &engine.Site{Schema: 1, Apply: true, Images: []string{a.Image}, Runtimes: []engine.Runtime{{Engine: a.Engine, Image: a.Image, Version: a.RuntimeVersion, Stages: []string{"unified"}, WeightsDigest: a.WeightsDigest, TokenizerDigest: a.TokenizerDigest, MaxNodes: 2}}}
	observe(t, s, now, v, 0)
	_, err = Deploy(ctx, s, op, d)
	code(t, err, "insufficient-devices")
	n := v.Nodes[0]
	v.Nodes = nil
	for j, dev := range n.Devices {
		dev.NVLink = nil
		n.Name = []string{"host", "other"}[j]
		n.UID = []string{"node1", "node2"}[j]
		n.DevicesAt = *now + 1
		n.GPUs = 1
		n.Devices = []Device{dev}
		v.Nodes = append(v.Nodes, n)
	}
	observe(t, s, now, v, 0)
	_, err = Deploy(ctx, s, op, d)
	check(t, err)
	work, err := Work(ctx, s, observer, "east")
	check(t, err)
	i := work.Intents[0]
	if work.Reserved["group"] != 2 {
		t.Fatal(work)
	}
	for _, ranks := range []int64{1, 2, 1} {
		*now++
		v.At = *now
		v.RequestID = model.NewID()
		v.Readbacks = []Readback{{ID: "group", Generation: i.Generation, Digest: i.Digest(), RuntimeVersion: a.RuntimeVersion, Ready: 1, Actual: 1, Warm: true, Measured: true, VerifiedRanks: ranks, WeightsDigest: a.WeightsDigest, TokenizerDigest: a.TokenizerDigest}}
		_, err = Observe(ctx, s, observer, v)
		check(t, err)
		if ranks == 2 {
			_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "group", Action: "PROMOTE"})
			check(t, err)
		}
		live, err := Live(ctx, s, scope)
		check(t, err)
		if (len(live) == 1) != (ranks == 2) {
			t.Fatal(ranks, live)
		}
	}
}
