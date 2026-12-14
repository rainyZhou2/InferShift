package compute

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/platform"
)

func testRollout(id, action, peer string, version, value int64) Mutation {
	q := Mutation{Header: header(version), ID: id, Action: action, Value: value}
	if action == "CANARY" {
		q.Peer = peer
		q.PeerVersion = 2
		q.Criteria = testCriteria()
	}
	return q
}

func testCriteria() *PromotionCriteria {
	return &PromotionCriteria{MinRequests: 100, MaxErrorBPS: 100, MinJointBPS: 9800}
}

func submitWindow(t *testing.T, s *control.Service, now int64, id string) {
	t.Helper()
	report := WindowReport{Header: header(2), Cluster: "east", Window: platform.DeploymentWindow{ID: id, Revision: 2, From: now - 30, Until: now, Requests: 100, Errors: 1, Joint: 98, GroupRequests: 1000}}
	_, err := ObserveWindow(t.Context(), s, observer, report)
	check(t, err)
}

func TestCanaryEvidenceGatesBlueGreenAndPromotion(t *testing.T) {
	for _, action := range []string{"CANARY", "PREPARE"} {
		for _, issue := range []string{"missing", "stale-revision", "wrong-observer", "overlap", "samples", "errors", "joint", "healthy"} {
			t.Run(action+"/"+issue, func(t *testing.T) {
				s, now, inv := setup(t)
				ctx := t.Context()
				for _, id := range []string{"main", "next"} {
					_, err := Deploy(ctx, s, op, deploy(id))
					check(t, err)
				}
				observe(t, s, now, inv, 0)
				_, err := Change(ctx, s, op, Mutation{Header: header(1), ID: "main", Action: "PROMOTE"})
				check(t, err)
				q := Mutation{Header: header(1), ID: "next", Action: action, Peer: "main", PeerVersion: 2, Criteria: testCriteria()}
				switchAction := "BLUE_GREEN"
				if action == "CANARY" {
					q.Value = 10
					switchAction = "PROMOTE"
				}
				_, err = Change(ctx, s, op, q)
				check(t, err)
				work, err := Work(ctx, s, observer, "east")
				check(t, err)
				if work.Changed["next"] != *now || work.Revisions["next"] != 2 || work.Weights["next"] != q.Value {
					t.Fatal(work)
				}
				*now += 29
				observe(t, s, now, inv, 0)
				post := WindowReport{Header: header(2), Cluster: "east", Window: platform.DeploymentWindow{ID: "next", Revision: 2, From: *now - 30, Until: *now, Requests: 100, Errors: 1, Joint: 98, GroupRequests: 1000}}
				actor := observer
				switch issue {
				case "stale-revision":
					post.Window.Revision = 1
				case "wrong-observer":
					actor.Subject = "unknown"
				case "samples":
					post.Window.Requests = 99
				case "errors":
					post.Window.Errors = 2
				case "joint":
					post.Window.Joint = 97
				}
				if issue != "missing" {
					_, err = ObserveWindow(ctx, s, actor, post)
					switch issue {
					case "stale-revision":
						code(t, err, "stale-version")
					case "wrong-observer":
						code(t, err, "wrong-observer")
					default:
						check(t, err)
						_, err = ObserveWindow(ctx, s, actor, post)
						check(t, err)
						post.Window.Joint--
						_, err = ObserveWindow(ctx, s, actor, post)
						code(t, err, "idempotency-conflict")
					}
					if issue == "overlap" {
						post.RequestID = model.NewID()
						_, err = ObserveWindow(ctx, s, actor, post)
						code(t, err, "stale-window")
						return
					}
				}
				_, err = Change(ctx, s, op, Mutation{Header: header(2), ID: "next", Action: switchAction})
				if issue != "healthy" {
					code(t, err, "business-evidence-required")
					return
				}
				check(t, err)
				live, err := Live(ctx, s, scope)
				check(t, err)
				if len(live) != 1 || live[0].ID != "next" || live[0].Weight != 100 {
					t.Fatal(live)
				}
				_, err = Change(ctx, s, op, Mutation{Header: header(3), ID: "next", Action: "ROLLBACK"})
				check(t, err)
				live, err = Live(ctx, s, scope)
				check(t, err)
				if len(live) != 1 || live[0].ID != "main" || live[0].Weight != 100 {
					t.Fatal(live)
				}
			})
		}
	}
}

func TestObserverWindowHTTPRequiresCompleteCounts(t *testing.T) {
	s, now, inv := setup(t)
	ctx := t.Context()
	_, err := Deploy(ctx, s, op, deploy("one"))
	check(t, err)
	observe(t, s, now, inv, 0)
	_, err = Change(ctx, s, op, Mutation{Header: header(1), ID: "one", Action: "PROMOTE"})
	check(t, err)
	*now += 29
	observe(t, s, now, inv, 0)
	q := WindowReport{Header: header(2), Cluster: "east", Window: platform.DeploymentWindow{ID: "one", Revision: 2, From: *now - 30, Until: *now, Requests: 10, Errors: 1, Joint: 10, GroupRequests: 10}}
	mux := http.NewServeMux()
	Register(mux, s)
	post := func() int {
		r := platform.With(httptest.NewRequest("POST", "/v1/compute/windows", bytes.NewReader(model.Canonical(q))), observer, false)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", q.RequestID)
		r.Header.Set("If-Match", `"2"`)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Code
	}
	if got := post(); got != 400 {
		t.Fatal(got)
	}
	q.Window.Joint = 9
	if got := post(); got != 200 {
		t.Fatal(got)
	}
}
