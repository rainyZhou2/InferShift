package workflow

import (
	"context"
	"errors"
	"fmt"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/governance"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/platform"
	"infershift/internal/store"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

type Step struct {
	Kind, When string
	DelaySec   int64
}
type Recipe struct {
	ID, Name, Trigger, Signal, Target, Plan string
	Version, EverySec                       int64
	Enabled                                 bool
	Steps                                   []Step
}
type definition struct {
	Recipe
	Owner  control.Identity
	Active string
}
type Entry struct {
	At                    int64
	Actor, Action, Result string
}
type Execution struct {
	Protection                                                    *Protection `json:",omitempty"`
	committed                                                     bool
	Evidence                                                      []StepEvidence
	evaluation                                                    *planner.Result
	observed                                                      *fleet.Cluster
	ID, Source, State, Digest                                     string
	Owner, Reviewer                                               control.Identity
	Recipe                                                        Recipe
	Index                                                         int
	Created, Version, Due, Deadline, ApprovedUntil, TargetVersion int64
	History                                                       []Entry
	Preview                                                       *model.Decision
}
type Command struct {
	RequestID, Action string
	ID, Digest        string `json:",omitempty"`
	Version           int64  `json:",omitempty"`
	Recipe            Recipe `json:",omitzero"`
}
type receipt struct{ Hash, ID string }

func boundPlan(p control.Plan, pool string) bool {
	return p.Request.Mode == "Guarded" && p.Reserved && len(p.Decision.Steps) > 0 &&
		slices.ContainsFunc(p.Decision.Steps[0].Limits, func(l model.Limit) bool { return l.Pool == pool })
}

func (r Recipe) valid() bool {
	if !model.ID.MatchString(r.ID) || !model.ID.MatchString(r.Target) || strings.TrimSpace(r.Name) == "" || utf8.RuneCountInString(r.Name) > 60 || strings.IndexFunc(r.Name, unicode.IsControl) >= 0 || len(r.Steps) < 1 || len(r.Steps) > 24 {
		return false
	}
	switch r.Trigger {
	case "ALARM":
		if fleet.AlarmLevel(r.Signal) == "" {
			return false
		}
	case "INTERVAL":
		if r.EverySec < 60 || r.EverySec > 2592000 {
			return false
		}
	case "MANUAL":
	default:
		return false
	}
	if r.Plan != "" && !model.ID.MatchString(r.Plan) {
		return false
	}
	for _, step := range r.Steps {
		if !slices.Contains([]string{"", "ALWAYS", "CRITICAL", "HEALTHY", "UNHEALTHY"}, step.When) {
			return false
		}
		switch step.Kind {
		case "CHECK", "REPORT", "DRAIN", "MAINTAIN", "ACTIVATE", "EVALUATE":
		case "WAIT":
			if step.DelaySec < 1 || step.DelaySec > 3600 {
				return false
			}
		case "HOLD", "REVOKE", "COMPENSATE":
			if r.Plan == "" {
				return false
			}
		default:
			return false
		}
	}
	return true
}
func (e *Execution) record(now int64, who, action, result string) {
	e.History = append(e.History, Entry{now, who, action, result})
}
func (e *Execution) save(tx *store.Tx) error {
	d := platform.Domain(e.Owner)
	k := d + e.ID
	e.Version++
	if e.observed != nil {
		m := e.observed.Latest()
		tx.Put("flow-sample/"+k+"/"+model.Hash(m), m)
	}
	if r := e.evaluation; r != nil {
		tx.Put("flow-preview/"+k+"/"+r.Decision.RequestID, r.Decision)
		tx.Put("proof/"+d+r.Decision.Proof, r.Evidence)
	}
	tx.Put("runs/"+k, e)
	tx.Put(fmt.Sprintf("timeline/%s%016d-%s", d, model.MaxInt-e.Created, e.ID), e.ID)
	switch e.State {
	case "RUNNING", "APPROVAL", "AUTHORIZED", "READBACK":
		tx.Put("flow/"+k, e.Due)
	default:
		tx.Delete("flow/" + k)
		key := "recipes/" + d + e.Recipe.ID
		var def definition
		if err := tx.Read(key, &def); err != nil {
			return err
		}
		if def.Active == e.ID {
			def.Active = ""
			tx.Put(key, def)
		}
	}
	return nil
}
func start(tx *store.Tx, def *definition, a control.Identity, source string, now int64, arm bool) (string, error) {
	if !def.Enabled || def.Active != "" {
		return "", model.Fail(409, "workflow-busy")
	}
	d := platform.Domain(a)
	e := Execution{Evidence: []StepEvidence{}, ID: model.NewID(), Recipe: def.Recipe, Source: source, Owner: a, State: "RUNNING", Created: now, Due: now, Deadline: now + 86400}
	e.record(now, a.Subject, "START", source)
	if arm {
		if err := e.arm(tx, *def, now); err != nil {
			return "", err
		}
	}
	def.Active = e.ID
	tx.Put("recipes/"+d+def.ID, def)
	return e.ID, e.save(tx)
}
func Change(ctx context.Context, s *control.Service, a control.Identity, c Command) (string, error) {
	if !model.ID.MatchString(c.RequestID) || c.Action != "SAVE" && !model.ID.MatchString(c.ID) {
		return "", model.Fail(400, "invalid-id")
	}
	review := c.Action == "APPROVE" || c.Action == "APPROVE_HOLD"
	if review && a.Role != "approver" || !review && a.Role != "operator" {
		return "", model.Fail(403, "forbidden")
	}
	d := platform.Domain(a)
	hash := model.Hash([]any{a, c})
	var id string
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		if err := governance.Check(tx, a); err != nil {
			return err
		}
		var prior receipt
		k := "flow-receipt/" + d + c.RequestID
		if err := tx.Read(k, &prior); err == nil {
			if prior.Hash != hash {
				return model.Fail(409, "idempotency-conflict")
			}
			id = prior.ID
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		now := s.Now().Unix()
		id = c.ID
		switch c.Action {
		case "SAVE":
			r := c.Recipe
			if !r.valid() {
				return model.Fail(400, "invalid-workflow")
			}
			id = r.ID
			var cluster fleet.Cluster
			if err := tx.Read("fleet/"+d+r.Target, &cluster); err != nil {
				return err
			}
			if cluster.State == "RETIRED" {
				return model.Fail(409, "retired")
			}
			if r.Plan != "" {
				var p control.Plan
				if err := tx.Read("plans/"+d+r.Plan, &p); err != nil {
					return err
				}
				if !boundPlan(p, cluster.Pool) {
					return model.Fail(409, "plan-unrelated")
				}
			}
			key := d + id
			var def definition
			if err := tx.Read("recipes/"+key, &def); err != nil && !errors.Is(err, store.Missing) {
				return err
			}
			if r.Version != def.Version {
				return model.Fail(412, "stale-version")
			}
			if def.Version == 0 {
				var count int
				if err := tx.Read("recipe-count/"+d, &count); err != nil && !errors.Is(err, store.Missing) {
					return err
				}
				if count >= 128 {
					return model.Fail(429, "workflow-limit")
				}
				tx.Put("recipe-count/"+d, count+1)
			}
			r.Version++
			def.Owner = a
			def.Recipe = r
			tx.Put("recipes/"+key, def)
			tx.Put("recipe-history/"+key+"/"+c.RequestID, def)
			tx.Delete("schedule/" + key)
			if r.Enabled && r.Trigger != "MANUAL" {
				due := now
				if r.Trigger == "INTERVAL" {
					due += r.EverySec
				}
				tx.Put("schedule/"+key, due)
			}
		case "START", "ARM_HOLD":
			if c.Action == "ARM_HOLD" && (!s.Guarded || !s.StrictObservations) {
				return model.Fail(409, "guard-disabled")
			}
			var def definition
			if err := tx.Read("recipes/"+d+id, &def); err != nil {
				return err
			}
			if def.Version != c.Version {
				return model.Fail(412, "stale-version")
			}
			var err error
			id, err = start(tx, &def, a, "MANUAL", now, c.Action == "ARM_HOLD")
			if err != nil {
				return err
			}
		case "APPROVE", "APPROVE_HOLD", "CANCEL":
			var e Execution
			if err := tx.Read("runs/"+d+id, &e); err != nil {
				return err
			}
			if e.Version != c.Version {
				return model.Fail(412, "stale-version")
			}
			if review {
				if (e.Protection != nil) != (c.Action == "APPROVE_HOLD") {
					return model.Fail(409, "wrong-approval-type")
				}
				if a.Subject == e.Owner.Subject || e.Protection != nil && e.Protection.Author == a.Subject {
					return model.Fail(403, "self-approval")
				}
				if e.State != "APPROVAL" || e.Digest != c.Digest || now >= e.Due {
					return model.Fail(409, "approval-expired")
				}
				e.State = "AUTHORIZED"
				e.Reviewer = a
				r := e.stepRecord()
				r.ApprovedAt = now
				r.Approver = a.Subject
				r.ApprovalID = c.RequestID
				r.Digest = c.Digest
				r.Result = "AUTHORIZED"
				e.ApprovedUntil = min(e.Deadline, now+120)
				if e.Protection != nil {
					e.ApprovedUntil = min(e.ApprovedUntil, e.Protection.Until)
				}
				e.Due = now
			} else {
				if e.State == "AUTHORIZED" && e.Protection != nil {
					var committed bool
					if err := tx.Read("flow-effect/"+d+e.stepRecord().RequestID, &committed); err == nil {
						return model.Fail(409, "already-submitted")
					} else if !errors.Is(err, store.Missing) {
						return err
					}
				} else if !slices.Contains([]string{"RUNNING", "APPROVAL"}, e.State) {
					return model.Fail(409, "invalid-state")
				}
				e.State = "CANCELLED"
				if e.Index < len(e.Recipe.Steps) {
					e.stepRecord().Result = "CANCELLED"
				}
			}
			e.record(now, a.Subject, c.Action, e.State)
			if err := e.save(tx); err != nil {
				return err
			}
		default:
			return model.Fail(400, "invalid-action")
		}
		tx.Put(k, receipt{hash, id})
		return nil
	})
	return id, err
}

func schedule(ctx context.Context, s *control.Service, k string) error {
	return store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var due int64
		now := s.Now().Unix()
		if err := tx.Read("schedule/"+k, &due); errors.Is(err, store.Missing) {
			return nil
		} else if err != nil {
			return err
		}
		if due > now {
			return nil
		}
		var def definition
		if err := tx.Read("recipes/"+k, &def); err != nil {
			return err
		}
		if err := governance.Check(tx, def.Owner); err != nil {
			var f *model.Fault
			if !errors.As(err, &f) {
				return err
			}
			tx.Put("schedule/"+k, now+60)
			return nil
		}
		src := "INTERVAL"
		if def.Trigger == "INTERVAL" {
			tx.Put("schedule/"+k, due+((now-due)/def.EverySec+1)*def.EverySec)
		} else {
			tx.Put("schedule/"+k, now+10)
			d := platform.Domain(def.Owner)
			var c fleet.Cluster
			if err := tx.Read("fleet/"+d+def.Target, &c); err != nil {
				return err
			}
			i := slices.IndexFunc(c.Alarms, func(v fleet.Alarm) bool { return v.Kind == def.Signal && v.Resolved == 0 })
			if i < 0 || def.Active != "" {
				return nil
			}
			src = c.Alarms[i].ID
			mk := "trigger/" + k + "/" + src
			var seen bool
			if err := tx.Read(mk, &seen); err == nil {
				return nil
			} else if !errors.Is(err, store.Missing) {
				return err
			}
			tx.Put(mk, true)
		}
		if def.Active != "" {
			return nil
		}
		_, err := start(tx, &def, def.Owner, src, now, false)
		return err
	})
}
