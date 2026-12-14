package fleet

import (
	"infershift/internal/testutil"
	"testing"
	"time"
)

func TestPolicyChangesKeepTelemetryGeneration(t *testing.T) {
	now := int64(900)
	s := Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(now, 0) }}
	ctx := t.Context()
	cmd := register()
	out, err := s.Command(ctx, admin, cmd)
	if err != nil {
		t.Fatal(err)
	}
	cmd.Action = "RULES"
	cmd.RequestID = "rules"
	cmd.Version = out.Version
	cmd.Rules.KV = 50
	if _, err = s.Command(ctx, admin, cmd); err != nil {
		t.Fatal(err)
	}
	m := Report{RequestID: "sample", ID: out.ID, Version: out.Version, Sample: Sample{At: now, GPUs: 10, Peers: []string{}, Healthy: true}}
	if _, err = s.Report(ctx, reporter, m); err != nil {
		t.Fatal(err)
	}
}
