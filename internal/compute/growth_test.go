package compute

import (
	"infershift/internal/fleet"
	"infershift/internal/model"
	"testing"
)

func TestDrainWaitsForCompetingWriterAndReadback(t *testing.T) {
	s, _, _ := setup(t)
	ctx := t.Context()
	_, err := Deploy(ctx, s, op, deploy("main"))
	check(t, err)
	_, err = Deploy(ctx, s, op, deploy("second"))
	check(t, err)
	plan, err := Work(ctx, s, observer, "east")
	check(t, err)
	q := Growth{Header: header(2), Cluster: "east", UID: plan.UID, ID: "main", Digest: plan.Intents[0].Digest(), ResourceVersion: "419", ObjectUID: "deployment-1", DeviceHash: plan.DeviceHash}
	_, err = WriteGrowth(ctx, s, observer, q)
	check(t, err)
	other := q
	other.Header = header(2)
	_, err = WriteGrowth(ctx, s, observer, other)
	code(t, err, "deployment-write-pending")
	cmd := fleet.Command{RequestID: model.NewID(), Version: 2, Action: "DRAIN", Config: permit().Config}
	_, err = s.Fleet().Command(ctx, op.FleetActor(), cmd)
	code(t, err, "deployment-write-pending")
	other.ID = "second"
	other.Digest = plan.Intents[1].Digest()
	_, err = WriteGrowth(ctx, s, observer, other)
	code(t, err, "growth-unavailable")
	plan, err = Work(ctx, s, observer, "east")
	check(t, err)
	if !plan.DrainPending || plan.Pending["main"].RequestID != q.RequestID {
		t.Fatal(plan)
	}
	resolve := q
	resolve.Header = header(2)
	resolve.Ticket = q.RequestID
	resolve.ReadVersion = "419"
	_, err = WriteGrowth(ctx, s, observer, resolve)
	code(t, err, "write-unconfirmed")
	resolve.ReadVersion = "420"
	_, err = WriteGrowth(ctx, s, observer, resolve)
	check(t, err)
	_, err = WriteGrowth(ctx, s, observer, resolve)
	check(t, err)
	result, err := s.Fleet().Command(ctx, op.FleetActor(), cmd)
	check(t, err)
	if result.State != "DRAINING" || result.Version != 3 {
		t.Fatal(result)
	}
	_, err = WriteGrowth(ctx, s, observer, other)
	code(t, err, "growth-unavailable")
}

func TestCompetingAgentCannotOpenSecondGrowth(t *testing.T) {
	s, _, _ := setup(t)
	ctx := t.Context()
	_, err := Deploy(ctx, s, op, deploy("main"))
	check(t, err)
	plan, err := Work(ctx, s, observer, "east")
	check(t, err)
	q := Growth{Header: header(2), Cluster: "east", UID: plan.UID, ID: "main", Digest: plan.Intents[0].Digest(), ResourceVersion: "419", ObjectUID: "deployment-1", DeviceHash: plan.DeviceHash}
	ch := make(chan error, 2)
	start := make(chan struct{})
	for range 2 {
		go func(q Growth) {
			q.RequestID = model.NewID()
			<-start
			_, err := WriteGrowth(ctx, s, observer, q)
			ch <- err
		}(q)
	}
	close(start)
	a, b := <-ch, <-ch
	if b == nil {
		a, b = b, a
	}
	check(t, a)
	code(t, b, "deployment-write-pending")
}
