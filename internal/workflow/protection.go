package workflow

import (
	"errors"
	"slices"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

// Protection is a single-use, independently reviewed stop. Ordinary runs never
// inherit this permission, even when they use the same recipe.
type Protection struct {
	Generation, RuleVersion, Until int64
	Decision, Author               string
	AlarmID                        string `json:",omitempty"`
}

func (r Recipe) protective() bool {
	return r.Trigger == "ALARM" && fleet.AlarmLevel(r.Signal) == "critical" && len(r.Steps) == 1 && r.Steps[0].Kind == "HOLD" && r.Steps[0].When == "CRITICAL" && r.Plan != ""
}

func (e *Execution) arm(tx *store.Tx, def definition, now int64) error {
	r := e.Recipe
	if !r.protective() {
		return model.Fail(400, "invalid-protection")
	}
	d := platform.Domain(e.Owner)
	var p control.Plan
	var c fleet.Cluster
	if err := tx.Read("fleet/"+d+r.Target, &c); err != nil {
		return err
	}
	if err := tx.Read("plans/"+d+r.Plan, &p); err != nil {
		return err
	}
	if !boundPlan(p, c.Pool) || p.ID != r.Plan || p.Domain != d || p.State != "COMMITTED" || !p.QuotaTracked || p.Expires <= now || !model.Digest.MatchString(p.Decision.Proof) || c.State != "ACTIVE" || c.Generation < 1 || c.ID != r.Target || slices.ContainsFunc(c.Alarms, func(a fleet.Alarm) bool { return a.Kind == r.Signal && a.Resolved == 0 }) {
		return model.Fail(409, "condition-changed")
	}
	e.State = "APPROVAL"
	e.Due = min(now+120, p.Expires)
	e.TargetVersion = p.Version
	e.Protection = &Protection{Generation: c.Generation, RuleVersion: c.RuleVersion, Until: e.Due, Decision: model.Hash(p.Decision), Author: def.Owner.Subject}
	e.Digest = e.holdDigest()
	record := e.stepRecord()
	record.Started, record.Generation, record.Pool, record.TargetVersion = now, c.Generation, c.Pool, p.Version
	record.Digest, record.Proof, record.Result = e.Digest, p.Decision.Proof, e.State
	e.record(now, e.Owner.Subject, "ARM_HOLD", e.State)
	return nil
}

func (e *Execution) holdDigest() string {
	bound := *e.Protection
	bound.AlarmID = ""
	return model.Hash([]any{"ARM_HOLD", e.ID, e.Owner, e.Recipe, e.TargetVersion, bound})
}

func (e *Execution) holdSignal(c fleet.Cluster, now int64) string {
	if !c.CriticalNow(e.Recipe.Signal, now) {
		return ""
	}
	for _, event := range c.Alarms {
		if event.Kind == e.Recipe.Signal && event.Level == "critical" && event.Resolved == 0 && event.AckAt == 0 && event.AckBy == "" && event.Opened > e.stepRecord().ApprovedAt && event.Opened <= now && model.ID.MatchString(event.ID) {
			return event.ID
		}
	}
	return ""
}

// Fence the exact approval, alarm, rule and recipe together with the transition.
// A worker that loses the response recovers the same alarm from the receipt.
func (e *Execution) claimAlarm(tx *store.Tx, c fleet.Cluster, id string, now int64) error {
	d := platform.Domain(e.Owner)
	key := d + e.Recipe.ID
	var def definition
	if err := tx.Read("recipes/"+key, &def); err != nil {
		return err
	}
	if !def.Enabled || def.Active != e.ID || def.Version != e.Recipe.Version || def.Owner.Subject != e.Protection.Author || c.Generation != e.Protection.Generation || c.RuleVersion != e.Protection.RuleVersion || c.State != "ACTIVE" || c.Pool != e.stepRecord().Pool || id == "" || e.holdSignal(c, now) != id {
		return model.Fail(409, "condition-changed")
	}
	trigger := "trigger/" + key + "/" + id
	var prior bool
	if err := tx.Read(trigger, &prior); err == nil {
		return model.Fail(409, "alarm-consumed")
	} else if !errors.Is(err, store.Missing) {
		return err
	}
	tx.Put(trigger, true)
	tx.Put("flow-alarm/"+d+e.stepRecord().RequestID, id)
	return nil
}
