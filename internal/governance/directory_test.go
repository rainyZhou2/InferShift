package governance

import (
	"net/http/httptest"
	"testing"
	"time"

	"infershift/internal/control"
	"infershift/internal/limits"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestScopedDirectoryAndQuotaEscalation(t *testing.T) {
	a := owner()
	s := &control.Service{DB: &testutil.Memory{}, Now: time.Now, DirectoryOwners: map[string]string{"team": "chat-prod/alice"}}
	ctx := t.Context()
	x := DirectoryChange{"root", 0, Unit{"research", "研发", "", "", limits.Quota{GPUs: 20, RPS: 40, InFlight: 60}}}
	if _, err := changeDirectory(ctx, s, a, x); err != nil {
		t.Fatal(err)
	}
	b := a
	b.Scope = "dev"
	b.Subject = "bob"
	if _, err := directory(ctx, s, b); err == nil {
		t.Fatal("ordinary project read all scopes")
	}
	x = DirectoryChange{"dev", 1, Unit{"dev", "项目", "research", "bob", limits.Quota{GPUs: 12, RPS: 20, InFlight: 20}}}
	for range 2 {
		if n, err := changeDirectory(ctx, s, a, x); err != nil || n != 2 {
			t.Fatal(n, err)
		}
	}
	if err := Allowed(ctx, s.DB, b); err != nil {
		t.Fatal(err)
	}
	outsider := b
	outsider.Subject = "alice"
	if err := Allowed(ctx, s.DB, outsider); err == nil {
		t.Fatal("cross-project operator escalation")
	}
	profile, err := store.Get[Profile](ctx, s.DB, "project/team/dev/")
	if err != nil || !profile.Enforced {
		t.Fatal(profile, err)
	}
	view, err := readView(httptest.NewRequest("GET", "/v1/access", nil), s, b)
	if err != nil || view.OrganizationCap == nil || view.OrganizationCap.GPUs != 12 {
		t.Fatal(view, err)
	}
	profile.Quota.GPUs = 0
	if _, err := Save(ctx, s, b, Change{"lift", profile}); err == nil {
		t.Fatal("zero means unlimited")
	}
	profile.Quota.GPUs = 10
	if _, err := Save(ctx, s, b, Change{"reduce", profile}); err != nil {
		t.Fatal(err)
	}
	x.RequestID = "extra"
	x.Unit.ID = "prod"
	x.Version = 2
	if _, err := changeDirectory(ctx, s, a, x); err == nil {
		t.Fatal("duplicate commitment")
	}
	x.Unit.Quota.GPUs = 8
	if _, err := changeDirectory(ctx, s, a, x); err != nil {
		t.Fatal(err)
	}
	x = DirectoryChange{"cycle", 3, Unit{"research", "new", "research", "", limits.Quota{GPUs: 21, RPS: 40, InFlight: 60}}}
	if _, err := changeDirectory(ctx, s, a, x); err == nil {
		t.Fatal("cycle")
	}
	x.Unit.Parent = ""
	x.Unit.Quota.RPS = 38
	if _, err := changeDirectory(ctx, s, a, x); err == nil {
		t.Fatal("parent budget lowered below commitments")
	}
}
