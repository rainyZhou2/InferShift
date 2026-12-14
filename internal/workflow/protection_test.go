package workflow

import (
	"testing"

	"infershift/internal/authority"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/store"
)

func TestAlarmHoldIsSingleUseAndBound(t *testing.T) {
	for _, change := range []string{"trigger", "expired", "rule", "plan", "edited", "cancel", "generation", "prior", "different", "resolved", "future", "not-critical", "ack", "warning-only", "stale-latency", "fresh-offline"} {
		t.Run(change, func(t *testing.T) {
			s, a, now, r := setup(t)
			ctx := t.Context()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			s.Guarded, s.StrictObservations = true, true
			s.Trust, s.KeyID, s.Issuer = 1, "test", "issuer"
			l := model.Limit{Pool: "alpha", Class: "chat", Ingress: "gw", RPS: 2}
			d := model.Decision{PlanID: "pilot", Verdict: "CANDIDATE", Proof: model.Hash(r), Steps: []model.Step{{Limits: []model.Limit{l}}}}
			p := control.Plan{ID: "pilot", Request: model.Evaluation{Mode: "Guarded", Scope: "app"}, Domain: "team/app/", Decision: d, State: "COMMITTED", Version: 7, Reserved: true, QuotaTracked: true, Expires: *now + 300, Applied: *now - 30, Commands: []authority.Payload{{Trust: 1, Issuer: "issuer", KeyID: "test", Limits: []model.Limit{l}}}}
			c, err := store.Get[fleet.Cluster](ctx, s.DB, "fleet/team/app/east")
			must(err)
			c.Alarms = nil
			write := func() {
				must(store.Update(ctx, s.DB, func(tx *store.Tx) error {
					tx.Put("plans/team/app/pilot", p)
					tx.Put("fleet/team/app/east", c)
					tx.Put("fences/"+l.Route(), map[string]any{"Owner": "team/app/pilot", "Epoch": 1, "Seq": 2})
					return nil
				}))
			}
			write()
			cmd := Command{RequestID: "arm", ID: r.ID, Version: 1, Action: "ARM_HOLD"}
			if _, err := Change(ctx, s, a, cmd); err == nil {
				t.Fatal("armed a non-protective workflow")
			}
			r.Plan = "pilot"
			if change == "warning-only" {
				r.Signal = "KV"
			}
			if change == "stale-latency" {
				r.Signal = "TTFT"
			}
			r.Steps = []Step{{Kind: "HOLD", When: "CRITICAL", DelaySec: 30}}
			_, err = Change(ctx, s, a, Command{RequestID: "save-hold", Action: "SAVE", Recipe: r})
			must(err)
			cmd.Version = 2
			s.Guarded = false
			if _, err := Change(ctx, s, a, cmd); err == nil {
				t.Fatal("armed while Guarded disabled")
			}
			s.Guarded = true
			board, err := list(ctx, s, a, "", "pilot")
			must(err)
			if len(board.Recipes) != 1 || board.Recipes[0].CanRequestHold != (change != "warning-only") {
				t.Fatal("unexpected request capability", board)
			}
			id, err := Change(ctx, s, a, cmd)
			if change == "warning-only" {
				if err == nil {
					t.Fatal("armed a warning-only signal")
				}
				return
			}
			must(err)
			k := "team/app/" + id
			load := func() Execution { e, err := store.Get[Execution](ctx, s.DB, "runs/"+k); must(err); return e }
			e := load()
			if e.State != "APPROVAL" || e.TargetVersion != 7 || !model.Digest.MatchString(e.Digest) {
				t.Fatal(e)
			}
			review := a
			review.Role = "approver"
			approve := Command{ID: id, Action: "APPROVE_HOLD", Digest: e.Digest, Version: e.Version, RequestID: "review"}
			if _, err := Change(ctx, s, review, approve); err == nil {
				t.Fatal("self approved")
			}
			review.Subject = "other"
			wrong := approve
			wrong.Action = "APPROVE"
			if _, err := Change(ctx, s, review, wrong); err == nil {
				t.Fatal("ordinary approval implicitly armed")
			}
			wrong = approve
			wrong.Digest = model.Hash("different")
			if _, err := Change(ctx, s, review, wrong); err == nil {
				t.Fatal("wrong digest")
			}
			_, err = Change(ctx, s, review, approve)
			must(err)
			must(advance(ctx, s, k))
			if e = load(); e.State != "AUTHORIZED" {
				t.Fatal("did not wait for alarm", e)
			}
			*now += 6
			event := fleet.Alarm{Kind: r.Signal, ID: "event", Level: "critical", Opened: *now}
			switch change {
			case "fresh-offline":
				c.History = []fleet.Sample{{At: *now, Healthy: true}}
			case "stale-latency":
				event.SampleAt = *now - 300
			case "expired":
				*now = e.ApprovedUntil
				event.Opened = *now
			case "plan":
				p.Version++
			case "generation":
				c.Generation++
			case "rule":
				c.RuleVersion++
			case "prior":
				event.Opened = e.Created
			case "different":
				event.Kind = "TTFT"
			case "future":
				event.Opened++
			case "not-critical":
				event.Level = "warning"
			case "resolved":
				event.Resolved = *now
			case "ack":
				event.AckAt = *now
			case "edited":
				r.Version = 2
				r.Enabled = false
				_, err = Change(ctx, s, a, Command{Action: "SAVE", RequestID: "edit", Recipe: r})
				must(err)
			case "cancel":
				_, err = Change(ctx, s, a, Command{ID: id, Action: "CANCEL", Version: e.Version, RequestID: "stop"})
				must(err)
			}
			c.Alarms = []fleet.Alarm{event}
			write()
			must(advance(ctx, s, k))
			must(advance(ctx, s, k))
			result, err := store.Get[control.Plan](ctx, s.DB, "plans/team/app/pilot")
			must(err)
			v := load()
			if change == "trigger" {
				if v.Protection == nil || v.Protection.AlarmID != event.ID || v.holdDigest() != v.Digest {
					t.Fatal("missing audit binding", v.Protection)
				}
				if result.State != "HOLD" || !result.Reserved || result.Commands[0].Limits[0].RPS != 0 || result.Version != 8 || v.State != "READBACK" || v.Evidence[0].ReceiptState != "HOLD" || v.Evidence[0].Approver != "other" {
					t.Fatalf("missing protected action %+v %+v", result, v)
				}
				seen, err := store.Get[bool](ctx, s.DB, "trigger/team/app/isolate/event")
				must(err)
				if !seen {
					t.Fatal("duplicate trigger possible")
				}
			} else if result.State != "COMMITTED" || result.Version != p.Version {
				t.Fatal("unexpected action", v)
			}
		})
	}
}
