package routing

import (
	"context"
	"slices"

	"infershift/internal/authority"
	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/platform"
	"infershift/internal/store"
)

type Binding control.RegionBinding
type Snapshot struct {
	policyDigest          string
	verified              map[string]platform.Target
	verifiedUntil         int64
	Permit                *authority.Permit `json:",omitempty"`
	Trust                 int64             `json:",omitempty"`
	Domain, PlanID, Plan  string
	At, Until, Generation int64
	Quota                 platform.Quota
	Policy                Policy
	Nodes                 []Node
	Bindings              []Binding
}

func (c Catalog) snapshot(ctx context.Context, domain, id string) (Snapshot, error) {
	return c.project(ctx, domain, id, "", "")
}

func (c Catalog) project(ctx context.Context, domain, id, ingress, actor string) (Snapshot, error) {
	managed := ingress != ""
	if !c.Guarded || c.StrictObservations && !managed {
		return Snapshot{}, model.Fail(403, "managed-routing-required")
	}
	if managed && (!model.ID.MatchString(ingress) || !model.ID.MatchString(actor)) {
		return Snapshot{}, model.Fail(403, "wrong-executor")
	}
	if managed && id == "follow" {
		selected, err := c.Follow(ctx, domain, ingress)
		if err != nil {
			return Snapshot{}, err
		}
		id = selected
	}
	at := c.Now().Unix()
	if managed && c.Pools != nil {
		var pools []string
		err := store.Update(ctx, c.DB, func(tx *store.Tx) error {
			var err error
			pools, err = control.RegionPools(tx, domain, id, ingress, actor)
			return err
		})
		if err != nil {
			return Snapshot{}, err
		}
		c.Live = func(ctx context.Context, s *control.Service, d string) ([]platform.Target, error) {
			return c.Pools(ctx, s, d, pools)
		}
	}
	v, err := c.view(ctx, domain)
	if err != nil {
		return Snapshot{}, err
	}
	if !c.Scheduler.valid(v.Policy) {
		return Snapshot{}, model.Fail(412, "stale-snapshot")
	}
	var projection control.RegionProjection
	err = store.Update(ctx, c.DB, func(tx *store.Tx) error {
		var policy struct{ Version int64 }
		if err := tx.Read("routing/policy/"+domain, &policy); err != nil {
			return err
		}
		if policy.Version != v.Policy.Version {
			return model.Fail(412, "stale-snapshot")
		}
		var err error
		v.Quota, err = platform.Limits(tx, domain)
		if err != nil {
			return err
		}
		if managed {
			var indexed bool
			projection, indexed, err = control.ReadRegionProjection(tx, domain, id, ingress, actor, at)
			if err != nil || indexed {
				return err
			}
		}
		projection, err = legacyProjection(tx, domain, id, ingress, actor, at)
		return err
	})
	if err != nil {
		return Snapshot{}, err
	}
	if !v.Quota.Allows(platform.Quota{RPS: projection.RPS, InFlight: projection.InFlight}) {
		return Snapshot{}, model.Fail(403, "project-quota")
	}
	v.Policy.TTFTms = min(v.Policy.TTFTms, projection.TTFTms)
	v.Policy.TPOTms = min(v.Policy.TPOTms, projection.TPOTms)
	out := Snapshot{Domain: domain, PlanID: id, Plan: projection.Plan, At: at, Generation: projection.Version, Quota: v.Quota, Policy: v.Policy, Nodes: v.Nodes, Permit: projection.Permit}
	if managed {
		out.Trust = c.Trust
	}
	if projection.Applied > 0 {
		out.Until = min(at+platform.RoutingTTL, projection.Expires)
		if out.Permit != nil {
			if out.Permit.Trust != out.Trust {
				return Snapshot{}, model.Fail(403, "invalid-permit")
			}
			out.Until = min(out.Until, out.Permit.Until)
		}
		if out.Until <= c.Now().Unix() {
			return Snapshot{}, model.Fail(403, "inactive-plan")
		}
	}
	for _, b := range projection.Bindings {
		if managed && b.Limit.Ingress != ingress {
			return Snapshot{}, model.Fail(412, "route-drift")
		}
		out.Bindings = append(out.Bindings, Binding(b))
	}
	if len(out.Bindings) == 0 {
		return Snapshot{}, model.Fail(422, "cold-grant-required")
	}
	return out, nil
}

func legacyProjection(tx *store.Tx, domain, id, ingress, actor string, at int64) (control.RegionProjection, error) {
	var out control.RegionProjection
	var plan control.Plan
	if err := tx.Read("plans/"+domain+id, &plan); err != nil {
		return out, err
	}
	managed := ingress != ""
	if managed && (actor == "" || plan.Policy.Regional[ingress] != actor) || !managed && len(plan.Policy.Regional) > 0 {
		return out, model.Fail(403, "wrong-executor")
	}
	live := plan.Reserved && plan.QuotaTracked && slices.Contains([]string{"VERIFYING", "COMMITTED"}, plan.State) && plan.Applied > 0 && plan.Applied <= at && plan.TelemetryUntil() > at
	dry := managed && plan.Applied == 0 && slices.Contains([]string{"PROPOSED", "APPROVED", "RESERVED", "APPLYING"}, plan.State)
	if !live && !dry || plan.Decision.Mode != "Guarded" || plan.Domain != domain || plan.ID != id || plan.Request.Mode != "Guarded" || !plan.Policy.Guarded || plan.Expires <= at || len(plan.Decision.Steps) == 0 || len(plan.Decision.Steps[0].Limits) > control.LegacyAtomicTargets || plan.Decision.Verdict != "CANDIDATE" || model.Hash(plan.Policy) != plan.Request.Policy {
		return out, model.Fail(403, "inactive-plan")
	}
	var current control.Manifest
	if err := tx.Read("current/"+domain, &current); err != nil {
		return out, err
	}
	if current.Snapshot != plan.Request.Snapshot || current.Policy != plan.Request.Policy || current.Calibration != plan.Request.Calibration {
		return out, model.Fail(412, "stale-snapshot")
	}
	var snap planner.Snapshot
	if err := tx.Read("inputs/"+domain+current.Snapshot, &snap); err != nil {
		return out, err
	}
	if model.Hash(snap) != current.Snapshot {
		return out, model.Fail(412, "stale-snapshot")
	}
	if managed && live {
		var err error
		out.Permit, err = control.ReadAtomicPermit(tx, plan, at)
		if err != nil {
			return out, err
		}
	}
	rows, reserved, err := control.ProjectBindings(plan, snap, managed)
	if err != nil {
		return out, err
	}
	for _, b := range rows {
		if !managed || b.Limit.Ingress == ingress {
			out.Bindings = append(out.Bindings, b)
		}
	}
	out.Plan, out.Applied, out.Version = model.Hash(plan.Decision), plan.Applied, plan.Version
	out.Expires = min(plan.Expires, plan.TelemetryUntil())
	out.RPS, out.InFlight = reserved.RPS, reserved.InFlight
	out.TTFTms, out.TPOTms = plan.Policy.TTFTms, plan.Policy.TPOTms
	return out, nil
}
