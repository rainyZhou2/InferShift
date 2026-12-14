package main

import (
	"infershift/internal/routing"
	"testing"
)

func TestStartupRequiresExplicitGuardAndPrivateEndpoints(t *testing.T) {
	cfg := config{Endpoints: []string{"https://region.test:2379"}, Control: "https://control.test", Gateway: "https://gate.test", ClockErrorMS: 20}
	if err := cfg.validate(); err == nil {
		t.Fatal("guard closed accepted")
	}
	cfg.Guarded = true
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	for _, u := range []string{"http://control.invalid", "https://bad/key", "https://good?redirect=other"} {
		cfg.Control = u
		if cfg.validate() == nil {
			t.Fatal(u)
		}
	}
	if routing.Origin("") {
		t.Fatal("empty origin accepted")
	}
}

func TestGuardedTextRequiresManagedLeaseEvidence(t *testing.T) {
	cfg := config{Guarded: true, Endpoints: []string{"https://ledger.test"}, Control: "https://control.test", Gateway: "https://gateway.test", ClockErrorMS: 10,
		Regional: routing.Regional{PlanID: "fixed", Clients: map[string]routing.Client{"spiffe://upstream": {TokenizerDigest: "bound"}}}}
	if cfg.validate() == nil {
		t.Fatal("allowed sending prompts without managed gateway verification")
	}
	cfg.Regional.Managed = true
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	cfg.Regional.Managed = false
	cfg.Regional.PlanID = "follow"
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	cfg.Regional.Backends = map[string]routing.Backend{"target": {URL: cfg.Control}}
	if cfg.validate() == nil {
		t.Fatal("engine origin equals management origin")
	}
}
