package compute

import (
	"fmt"
	"strings"
	"testing"

	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/store"
)

func TestArchiveRequiresIdleReadbackAndPreservesIDs(t *testing.T) {
	s, now, inv := setup(t)
	ctx := t.Context()
	_, err := Deploy(ctx, s, op, deploy("old"))
	check(t, err)
	release := Mutation{Header: header(1), ID: "old", Action: "ARCHIVE"}
	_, err = Change(ctx, s, op, release)
	code(t, err, "deployment-active")
	observe(t, s, now, inv, 0)
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "old", Action: "SCALE", Value: 0})
	check(t, err)
	release.Header = header(2)
	_, err = Change(ctx, s, op, release)
	code(t, err, "deployment-active")
	observe(t, s, now, inv, 0)
	version := ModelArchive{Header: header(1), Model: "chat", ArtifactVersion: "v1"}
	_, err = ArchiveModel(ctx, s, op, version)
	code(t, err, "model-referenced")
	check(t, store.Update(ctx, s.DB, func(tx *store.Tx) error { tx.Delete("compute/ref/" + scope + "chat/v1"); return nil }))
	_, err = ArchiveModel(ctx, s, op, version)
	code(t, err, "model-referenced")
	for range 2 {
		_, err = Change(ctx, s, op, release)
		check(t, err)
	}
	_, err = Deploy(ctx, s, op, deploy("old"))
	code(t, err, "deployment-exists")
	for range 2 {
		_, err = ArchiveModel(ctx, s, op, version)
		check(t, err)
	}
	page, err := History(ctx, s, scope, "")
	check(t, err)
	if len(page.Items) != 2 || page.Next != "" {
		t.Fatal(page)
	}
	_, err = Publish(ctx, s, op, Publication{Header: header(0), Artifact: page.Items[0].Artifact})
	code(t, err, "version-exists")
	view, err := Summary(ctx, s, scope)
	check(t, err)
	if len(view.Artifacts) != 0 || len(view.Clusters[0].Releases) != 0 || view.UsedGPUs != 0 {
		t.Fatal(view)
	}
	keys, err := s.DB.Scan(ctx, "compute/history/"+scope, "", 2)
	check(t, err)
	row := page.Items[0]
	row.Artifact.Model = "different"
	check(t, store.Update(ctx, s.DB, func(tx *store.Tx) error { tx.Put(keys[0], row); return nil }))
	_, err = History(ctx, s, scope, "")
	code(t, err, "archive-corrupt")
}

func TestRepeatedPublishAndArchiveBeyondLiveLimits(t *testing.T) {
	s, now, inv := setup(t)
	ctx := t.Context()
	for n := range 1025 {
		v := fmt.Sprintf("v-%d", n)
		a := Artifact{Model: "a", Version: v, Engine: "sglang", Image: "repo/a@sha256:" + strings.Repeat("b", 64)}
		_, err := Publish(ctx, s, op, Publication{Header: header(0), Artifact: a})
		check(t, err)
		if n < 129 {
			d := deploy(fmt.Sprintf("d-%d", n))
			d.Spec.Model, d.Spec.Version = a.Model, v
			_, err = Deploy(ctx, s, op, d)
			check(t, err)
			if n%10 == 0 {
				*now++
				_, err = s.Fleet().Report(ctx, observer.FleetActor(), fleet.Report{RequestID: model.NewID(), ID: "east", Version: 2, Sample: fleet.Sample{At: *now, GPUs: 2, Healthy: true, Peers: []string{}}})
				check(t, err)
				inv.Nodes[0].DevicesAt = *now
			}
			observe(t, s, now, inv, 0)
			_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: d.Spec.ID, Action: "SCALE", Value: 0})
			check(t, err)
			observe(t, s, now, inv, 0)
			_, err = Change(ctx, s, op, Mutation{Header: header(2), ID: d.Spec.ID, Action: "ARCHIVE"})
			check(t, err)
		}
		_, err = ArchiveModel(ctx, s, op, ModelArchive{Header: header(1), Model: "a", ArtifactVersion: v})
		check(t, err)
	}
	seen := map[string]bool{}
	after := ""
	for {
		page, err := History(ctx, s, scope, after)
		check(t, err)
		for _, item := range page.Items {
			if seen[item.RequestID] {
				t.Fatal("repeated archive", item)
			}
			seen[item.RequestID] = true
		}
		if page.Next == "" {
			break
		}
		after = page.Next
	}
	if len(seen) != 1154 {
		t.Fatal("incomplete archive", len(seen))
	}
}
