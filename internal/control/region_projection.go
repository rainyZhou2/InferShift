package control

import (
	"crypto/sha256"
	"errors"
	"slices"
	"strconv"

	"infershift/internal/authority"
	"infershift/internal/limits"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
)

// LegacyAtomicTargets is the largest group issued before region indexes.
const LegacyAtomicTargets = 64

type RegionBinding struct {
	Limit                   model.Limit
	Model, Zone, Config     string
	Input, Output, Priority int64
}

// ProjectBindings validates the complete allocation before any ingress filter.
// The project quota covers every reserved route, including retries.
func ProjectBindings(plan Plan, snap planner.Snapshot, managed bool) ([]RegionBinding, limits.Quota, error) {
	if len(plan.Decision.Steps) == 0 || len(plan.Decision.Steps[0].Limits) > planner.MaxAtomicTargets {
		return nil, limits.Quota{}, model.Fail(412, "route-drift")
	}
	pools := make(map[string]planner.Pool, len(snap.Pools))
	classes := make(map[string]planner.Class, len(plan.Policy.Classes))
	for _, p := range snap.Pools {
		pools[p.ID] = p
	}
	for _, cl := range plan.Policy.Classes {
		classes[cl.Name] = cl
	}
	var reserved limits.Quota
	var out []RegionBinding
	for _, l := range plan.Decision.Steps[0].Limits {
		p, cl := pools[l.Pool], classes[l.Class]
		if l.InFlight < 1 || l.InFlight > model.MaxInt-reserved.InFlight || l.RPS <= 0 || l.RPS > model.MaxInt-reserved.RPS || l.Retry < 0 || l.Retry > model.MaxInt-reserved.RPS-l.RPS {
			return nil, limits.Quota{}, model.Fail(412, "route-drift")
		}
		reserved.InFlight += l.InFlight
		reserved.RPS += l.RPS + l.Retry
		if !managed && !snap.SourceLost && len(p.Prefix[l.Class]) > 0 {
			// A length-only prefix proof cannot guarantee that this prompt is pinned.
			continue
		}
		if p.ID == "" || cl.Name == "" || p.Ingress != l.Ingress || !slices.Contains(cl.Models, p.Model) || !slices.Contains(cl.Zones, p.Zone) || p.Config != plan.Config[l.Route()] || !slices.Contains([]string{"new", "replayable"}, cl.Session) {
			return nil, limits.Quota{}, model.Fail(412, "route-drift")
		}
		out = append(out, RegionBinding{l, p.Model, p.Zone, p.Config, cl.Input, cl.Output, min(cl.Priority, 3)})
	}
	return out, reserved, nil
}

type RegionProjection struct {
	Plan, Executor                                           string
	Applied, Version, Expires, TTFTms, TPOTms, RPS, InFlight int64
	Bindings                                                 []RegionBinding
	Permit                                                   *authority.Permit
}

type regionIndex struct {
	Plan, Atomic, Resources string
	Current                 Manifest
	TTFTms, TPOTms          int64
	Quota                   limits.Quota
	Digests                 map[string]string
}

type regionRoutes struct {
	Executor string
	Bindings []RegionBinding
}

type regionState struct {
	Plan, Atomic, Resources, State                   string
	Version, Applied, Expires, TelemetryUntil, Trust int64
	Reserved, QuotaTracked                           bool
}

func regionBucket(key, ingress string) string {
	sum := sha256.Sum256([]byte(ingress))
	return "regional-routes/" + key + "/" + strconv.Itoa(int(sum[0]%16))
}

func indexedRegions(p Plan) bool {
	return p.Request.AtomicShards && len(p.Decision.Steps) > 0 && len(p.Decision.Steps[0].Limits) > LegacyAtomicTargets
}

// The immutable routes and the decision are written by the same proposal CAS.
// A bounded bucket count keeps the transaction independent of the ingress count.
func prepareRegions(tx *store.Tx, p Plan, snap planner.Snapshot) error {
	if !indexedRegions(p) {
		return nil
	}
	if p.Request.Mode != "Guarded" || !p.Policy.Guarded || p.Decision.Mode != "Guarded" || p.Decision.Verdict != "CANDIDATE" || p.Decision.PlanID != p.ID || !model.Digest.MatchString(p.Decision.AtomicDigest) || model.Hash(snap) != p.Request.Snapshot || model.Hash(p.Policy) != p.Request.Policy {
		return model.Fail(412, "stale-snapshot")
	}
	rows, quota, err := ProjectBindings(p, snap, true)
	if err != nil {
		return err
	}
	idx := regionIndex{Plan: model.Hash(p.Decision), Atomic: p.Decision.AtomicDigest, Resources: model.Hash(p.Charges), Current: Manifest{Snapshot: p.Request.Snapshot, Policy: p.Request.Policy, Calibration: p.Request.Calibration}, TTFTms: p.Policy.TTFTms, TPOTms: p.Policy.TPOTms, Quota: quota, Digests: map[string]string{}}
	buckets := map[string]map[string]*regionRoutes{}
	for _, row := range rows {
		ingress := row.Limit.Ingress
		key := regionBucket(p.key(), ingress)
		if buckets[key] == nil {
			buckets[key] = map[string]*regionRoutes{}
		}
		cell := buckets[key][ingress]
		if cell == nil {
			cell = &regionRoutes{Executor: p.Policy.Regional[ingress]}
			buckets[key][ingress] = cell
		}
		cell.Bindings = append(cell.Bindings, row)
	}
	for key, bucket := range buckets {
		for ingress, cell := range bucket {
			idx.Digests[ingress] = model.Hash(cell)
		}
		tx.Put(key, bucket)
	}
	tx.Put("regional-index/"+p.key(), idx)
	return nil
}

// Every state transition, including HOLD and revocation, replaces this row
// together with the full plan. A preparing lease alone never becomes live.
func saveRegionState(tx *store.Tx, p Plan) {
	if !indexedRegions(p) {
		return
	}
	state := regionState{Plan: model.Hash(p.Decision), Atomic: p.Decision.AtomicDigest, Resources: model.Hash(p.Charges), State: p.State, Version: p.Version, Applied: p.Applied, Expires: p.Expires, TelemetryUntil: p.TelemetryUntil(), Reserved: p.Reserved, QuotaTracked: p.QuotaTracked}
	if rows := p.Decision.Steps[0].Limits; p.Applied > 0 && len(p.Commands) == len(rows) {
		state.Trust = p.Commands[0].Trust
		for i, cmd := range p.Commands {
			if len(cmd.Limits) != 1 || cmd.Trust != state.Trust || cmd.Audience != rows[i].Ingress || cmd.Limits[0] != rows[i] {
				state.Trust = 0
				break
			}
		}
	}
	tx.Put("regional-state/"+p.key(), state)
}

// RegionPools is a scoped lookup hint. ReadRegionProjection must confirm the
// current plan, proof and group before a regional snapshot can be returned.
func RegionPools(tx *store.Tx, domain, id, ingress, actor string) ([]string, error) {
	key := domain + id
	var bucket map[string]regionRoutes
	var rows []RegionBinding
	if err := tx.Read(regionBucket(key, ingress), &bucket); errors.Is(err, store.Missing) {
		var p Plan
		if err := tx.Read("plans/"+key, &p); err != nil {
			return nil, err
		}
		if actor == "" || p.Policy.Regional[ingress] != actor || len(p.Decision.Steps) == 0 || indexedRegions(p) {
			return nil, model.Fail(403, "wrong-executor")
		}
		for _, l := range p.Decision.Steps[0].Limits {
			if l.Ingress == ingress {
				rows = append(rows, RegionBinding{Limit: l})
			}
		}
	} else if err != nil {
		return nil, err
	} else {
		cell := bucket[ingress]
		if actor == "" || cell.Executor != actor {
			return nil, model.Fail(403, "wrong-executor")
		}
		rows = cell.Bindings
	}
	if len(rows) == 0 || len(rows) > planner.MaxAtomicIngress {
		return nil, model.Fail(403, "wrong-executor")
	}
	pools := make([]string, len(rows))
	for i, b := range rows {
		if b.Limit.Ingress != ingress {
			return nil, model.Fail(412, "route-drift")
		}
		pools[i] = b.Limit.Pool
	}
	return pools, nil
}

// ReadRegionProjection returns found=false only for an unindexed plan. A
// missing bucket, stale input, or expired live permit cannot become dry-run.
func ReadRegionProjection(tx *store.Tx, domain, id, ingress, actor string, now int64) (RegionProjection, bool, error) {
	key := domain + id
	var out RegionProjection
	var state regionState
	if err := tx.Read("regional-state/"+key, &state); errors.Is(err, store.Missing) {
		return out, false, nil
	} else if err != nil {
		return out, false, err
	}
	dry := state.Applied == 0 && slices.Contains([]string{"PROPOSED", "APPROVED", "RESERVED", "APPLYING"}, state.State)
	live := state.Reserved && state.QuotaTracked && state.Applied > 0 && state.Applied <= now && state.TelemetryUntil > now && slices.Contains([]string{"VERIFYING", "COMMITTED"}, state.State)
	if !model.ID.MatchString(ingress) || !model.ID.MatchString(id) || !dry && !live || state.Expires <= now || state.Version <= 0 {
		return out, true, model.Fail(403, "inactive-plan")
	}
	if err := tx.SameRevision("plans/"+key, "regional-state/"+key); err != nil {
		return out, true, err
	}
	bucketKey := regionBucket(key, ingress)
	keys := []string{"regional-index/" + key, bucketKey, "current/" + domain}
	if live {
		keys = append(keys, "regional-group/"+key, "atomic-live/"+key)
	}
	if err := tx.Prefetch(keys); err != nil {
		return out, true, err
	}
	if err := tx.SameRevision("regional-index/"+key, bucketKey); err != nil {
		return out, true, err
	}
	var idx regionIndex
	var current Manifest
	var bucket map[string]regionRoutes
	if err := tx.Read("regional-index/"+key, &idx); err != nil {
		return out, true, err
	}
	if actor == "" || idx.Digests[ingress] == "" {
		return out, true, model.Fail(403, "wrong-executor")
	}
	if err := tx.Read(bucketKey, &bucket); err != nil {
		return out, true, err
	}
	cell := bucket[ingress]
	if cell.Executor != actor || len(cell.Bindings) == 0 || len(cell.Bindings) > planner.MaxAtomicIngress || model.Hash(cell) != idx.Digests[ingress] {
		return out, true, model.Fail(403, "wrong-executor")
	}
	if err := tx.Read("current/"+domain, &current); err != nil {
		return out, true, err
	}
	if idx.Plan != state.Plan || idx.Atomic != state.Atomic || idx.Resources != state.Resources || current.Snapshot != idx.Current.Snapshot || current.Policy != idx.Current.Policy || current.Calibration != idx.Current.Calibration {
		return out, true, model.Fail(412, "stale-snapshot")
	}
	// Publish commits the approved input and current manifest together. Check
	// that neither was independently removed or replaced after indexing.
	if err := tx.SameRevision("current/"+domain, "inputs/"+domain+current.Snapshot); err != nil {
		return out, true, err
	}
	if live {
		if err := tx.SameRevision("regional-group/"+key, "activation/"+key); err != nil {
			return out, true, err
		}
		var permit authority.Permit
		var group string
		if err := tx.Read("regional-group/"+key, &group); err != nil {
			return out, true, err
		}
		if err := tx.Read("atomic-live/"+key, &permit); err != nil {
			return out, true, err
		}
		if !permit.Valid() || permit.Group != group || permit.Plan != idx.Plan || permit.Atomic != idx.Atomic || permit.Resources != idx.Resources || permit.Until <= now || permit.Until > min(state.Expires, state.TelemetryUntil) || permit.Trust != state.Trust {
			return out, true, model.Fail(409, "inactive-group")
		}
		out.Permit = &permit
	}
	out.Executor, out.Plan, out.Bindings = actor, idx.Plan, cell.Bindings
	out.Applied, out.Version, out.Expires = state.Applied, state.Version, state.Expires
	out.TTFTms, out.TPOTms = idx.TTFTms, idx.TPOTms
	out.RPS, out.InFlight = idx.Quota.RPS, idx.Quota.InFlight
	return out, true, nil
}
