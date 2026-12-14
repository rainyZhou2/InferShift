package governance

import (
	"infershift/internal/control"
	"infershift/internal/limits"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"sync"
	"testing"
	"time"
)

func owner() control.Identity {
	return control.Identity{Tenant: "team", Scope: "chat-prod", Role: "operator", Subject: "alice"}
}
func TestMembershipRevocationAndCAS(t *testing.T) {
	s := &control.Service{DB: &testutil.Memory{}, Now: time.Now}
	ctx := t.Context()
	a := owner()
	b := a
	b.Subject = "bob"
	b.Role = "sre"
	cmd := Change{RequestID: "create", Profile: Profile{Organization: "组织", Project: "业务", Enforced: true, Members: []Member{{Subject: "alice", Role: "operator"}, {Subject: "bob", Role: "sre"}}}}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			v, err := Save(ctx, s, a, cmd)
			if err != nil || v != 1 {
				t.Error(v, err)
			}
		})
	}
	wg.Wait()
	if err := Allowed(ctx, s.DB, b); err != nil {
		t.Fatal(err)
	}
	cmd.RequestID = "disable"
	cmd.Profile.Members[1].Disabled = true
	if _, err := Save(ctx, s, a, cmd); err == nil {
		t.Fatal("stale save")
	}
	cmd.Profile.Version = 1
	if _, err := Save(ctx, s, b, cmd); err == nil {
		t.Fatal("self promotion")
	}
	if _, err := Save(ctx, s, a, cmd); err != nil {
		t.Fatal(err)
	}
	if err := Allowed(ctx, s.DB, b); err == nil {
		t.Fatal("revoked subject")
	}
	cmd.RequestID = "lower"
	cmd.Profile.Version = 2
	cmd.Profile.Quota.RPS = 2
	if err := store.Update(ctx, s.DB, func(tx *store.Tx) error { return limits.Apply(tx, "team/chat-prod/", limits.Quota{RPS: 10}) }); err != nil {
		t.Fatal(err)
	}
	if _, err := Save(ctx, s, a, cmd); err == nil {
		t.Fatal("lowered below reservation")
	}
}
