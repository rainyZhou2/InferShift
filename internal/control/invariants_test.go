package control

import (
	"infershift/internal/model"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"infershift/internal/topology"
	"testing"
)

func TestTopologyBeforeSigningAndAfterActivation(t *testing.T) {
	for _, stage := range []string{"APPLYING", "VERIFYING"} {
		r := strictFixture(t, false)
		p := r.propose(t, "fault")
		for _, op := range []string{"APPROVE", "RESERVE", "APPLY"} {
			p = r.advance(t, p, op)
		}
		ctx := t.Context()
		if stage == "VERIFYING" {
			if err := r.d.Deliver(ctx, p.key()); err != nil {
				t.Fatal(err)
			}
		}
		pool := r.b.Snapshot.Pools[0]
		v := topology.Reading{RequestID: model.NewID(), Cluster: pool.ID, Pool: pool.ID, Generation: 2, Sequence: 1, Watermark: r.Now().Unix(), Config: pool.Config, Hardware: model.Hash(pool), Resources: map[string]topology.Measurement{"p-b": {}}, Down: []string{"power-b"}}
		if _, err := r.RecordTopology(ctx, user("observer"), v); err != nil {
			t.Fatal(err)
		}
		var err error
		if stage == "VERIFYING" {
			err = r.d.Monitor(ctx, p.key())
		} else {
			err = r.d.Deliver(ctx, p.key())
		}
		p = r.load(t, "fault")
		if err != nil || p.State != "HOLD" || !p.Reserved {
			t.Fatal(err, p.State)
		}
		for _, c := range p.Commands {
			if c.Limits[0].RPS != 0 {
				t.Fatal(c.ID)
			}
		}
	}
}
func TestStrictStaticTopologyNeedsExplicitApproval(t *testing.T) {
	r := setup(t)
	r.StrictObservations = true
	b := r.b
	b.Policy.Observer = "observer"
	b.Snapshot.Revision++
	b.Policy.Revision++
	if _, err := Publish(t.Context(), r.DB, b); err != nil {
		t.Fatal(err)
	}
	r.e = testutil.Bind(b, r.e)
	r.expectUnknown(t, "missing", "topology-required")
}
func TestConsumptionBoundToContiguousSequence(t *testing.T) {
	r := setup(t)
	ingest := func(d string, start, end int64, boot string) error {
		return store.Update(t.Context(), r.DB, func(tx *store.Tx) error {
			return AdvanceStreams(tx, "stream-test", []StreamRange{{"worker", boot, start, end}}, model.Hash(d))
		})
	}
	if err := ingest("a", 1, 4, "boot"); err != nil {
		t.Fatal(err)
	}
	if ingest("b", 4, 8, "boot") == nil || ingest("b", 6, 8, "boot") == nil || ingest("b", 5, 8, "restart") == nil {
		t.Fatal("gap or overlap")
	}
	if err := ingest("b", 5, 8, "boot"); err != nil {
		t.Fatal(err)
	}
	if ingest("a", 9, 12, "boot") == nil {
		t.Fatal("reused digest")
	}
}
