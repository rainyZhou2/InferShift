package main

import (
	"encoding/json"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	"infershift/internal/model"
	"infershift/internal/routing"
	"infershift/internal/testutil"
)

func TestRenderedRouterStartup(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("requires Helm")
	}
	const chart = "../../deploy/router"
	for _, tc := range []struct {
		name    string
		options []string
		timeout int64
	}{
		{"default", nil, 0},
		{"disabled", []string{"--set", "config.Regional.ReadinessTimeoutMS=0"}, 0},
		{"chat", []string{"-f", chart + "/chat-values.yaml"}, 0},
		{"recovery", []string{"-f", chart + "/recovery.yaml"}, 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"template", "test", chart, "--set", "config.Guarded=true"}
			out, err := exec.Command("helm", append(args, tc.options...)...).Output()
			if err != nil {
				t.Fatal(err)
			}
			_, rest, ok := strings.Cut(string(out), "\n  config.json: ")
			line, _, _ := strings.Cut(rest, "\n")
			var raw string
			if !ok || json.Unmarshal([]byte(line), &raw) != nil {
				t.Fatal("missing quoted router config")
			}
			var cfg config
			if err := model.Decode([]byte(raw), &cfg); err != nil {
				t.Fatal(err)
			}
			if err := cfg.validate(); err != nil || cfg.Regional.ReadinessTimeoutMS != tc.timeout {
				t.Fatal("invalid rendered config", err, cfg.Regional.ReadinessTimeoutMS)
			}
			if _, err := routing.NewPlane(cfg.Regional, &testutil.Memory{}, routing.Remote{}, http.DefaultTransport, time.Now); err != nil {
				t.Fatal(err)
			}
		})
	}
}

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
