package compute

import (
	"context"
	"errors"
	"fmt"

	"infershift/internal/compute/engine"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

type approvedPermit struct {
	Permit
	Operator string
}

type receipt struct {
	Digest, Actor, Action string
	At                    int64
	Result                Result
}

func optional(tx *store.Tx, key string, dst any) error {
	err := tx.Read(key, dst)
	if errors.Is(err, store.Missing) {
		return nil
	}
	return err
}

func write(ctx context.Context, s *control.Service, a control.Identity, h Header, action string, body any, apply func(*store.Tx, string, int64) (Result, error)) (Result, error) {
	var out Result
	if a.Role != "operator" {
		return out, model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(h.RequestID) {
		return out, model.Fail(400, "invalid-key")
	}
	domain := platform.Domain(a)
	key := "compute/receipt/" + domain + h.RequestID
	digest := model.Hash([]any{action, a.Subject, body})
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var prior receipt
		if err := tx.Read(key, &prior); err == nil {
			if prior.Digest != digest {
				return model.Fail(409, "idempotency-conflict")
			}
			out = prior.Result
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		now := s.Now().Unix()
		var err error
		out, err = apply(tx, domain, now)
		if err != nil {
			return err
		}
		row := receipt{digest, a.Subject, action, now, out}
		tx.Put(key, row)
		tx.Put(fmt.Sprintf("compute/log/%s%016d/%s", domain, model.MaxInt-now, h.RequestID), row)
		return nil
	})
	return out, err
}

func Authorize(ctx context.Context, s *control.Service, a control.Identity, p Permit) (Result, error) {
	return write(ctx, s, a, p.Header, "PERMIT", p, func(tx *store.Tx, d string, _ int64) (Result, error) {
		c, r := p.Config, p.Rules
		_, known := engine.Lookup(c.Engine)
		if p.Version != 0 || p.Cloud != "" && !model.ID.MatchString(p.Cloud) || !known || !dnsName(c.Pool) || !model.ID.MatchString(p.UID) || !fleet.ValidRegistration(c, r) {
			return Result{}, model.Fail(400, "invalid-config")
		}
		var owner string
		if err := optional(tx, "compute/uid/"+p.UID, &owner); err != nil {
			return Result{}, err
		}
		if owner != "" {
			return Result{}, model.Fail(409, "cluster-bound")
		}
		var old Permit
		if err := optional(tx, "compute/permit/"+d+c.ID, &old); err != nil {
			return Result{}, err
		}
		if old.UID != "" {
			return Result{}, model.Fail(409, "cluster-bound")
		}
		var existing fleet.Cluster
		if err := optional(tx, "fleet/"+d+c.ID, &existing); err != nil {
			return Result{}, err
		}
		if existing.ID != "" && (existing.Source != c.Source || existing.Pool != c.Pool || existing.State == "RETIRED") {
			return Result{}, model.Fail(409, "cluster-bound")
		}
		tx.Put("compute/uid/"+p.UID, d+c.ID)
		tx.Put("compute/permit/"+d+c.ID, approvedPermit{p, a.Subject})
		return Result{c.ID, "AUTHORIZED", 1}, nil
	})
}

func Enroll(ctx context.Context, s *control.Service, a control.Identity, q Enrollment) (Result, error) {
	if a.Role != "observer" {
		return Result{}, model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(q.RequestID) || !model.ID.MatchString(q.Cluster) || q.Version != 0 {
		return Result{}, model.Fail(400, "invalid-enrollment")
	}
	d := platform.Domain(a)
	var p approvedPermit
	key := "compute/enrollment/" + d + q.RequestID
	hash := model.Hash([]any{a.Subject, q})
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		if err := tx.Read("compute/permit/"+d+q.Cluster, &p); err != nil {
			return err
		}
		if p.UID != q.UID || p.Config.Source != a.Subject || p.Operator == "" {
			return model.Fail(403, "wrong-observer")
		}
		var prior string
		if err := optional(tx, key, &prior); err != nil {
			return err
		}
		if prior != "" && prior != hash {
			return model.Fail(409, "idempotency-conflict")
		}
		if prior == "" {
			tx.Put(key, hash)
		}
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	c, err := store.Get[fleet.Cluster](ctx, s.DB, "fleet/"+d+q.Cluster)
	if err == nil {
		if c.Source != a.Subject || c.Pool != p.Config.Pool || c.State == "RETIRED" {
			return Result{}, model.Fail(403, "wrong-observer")
		}
		return Result{c.ID, "REGISTERED", 1}, nil
	}
	if !errors.Is(err, store.Missing) {
		return Result{}, err
	}
	// Only the immutable, operator-approved configuration may be registered.
	actor := fleet.Actor{Role: "operator", Subject: p.Operator, Domain: d}
	v, err := s.Fleet().Command(ctx, actor, fleet.Command{RequestID: p.RequestID, Config: p.Config, Action: "REGISTER", Rules: p.Rules})
	return Result{v.ID, v.State, v.Version}, err
}

func bound(tx *store.Tx, a control.Identity, id string) (fleet.Cluster, Permit, error) {
	var c fleet.Cluster
	var p Permit
	if a.Role != "observer" || !model.ID.MatchString(id) {
		return c, p, model.Fail(403, "forbidden")
	}
	key := platform.Domain(a) + id
	if err := tx.Read("compute/permit/"+key, &p); err != nil {
		return c, p, err
	}
	if err := tx.Read("fleet/"+key, &c); err != nil {
		return c, p, err
	}
	if c.State == "RETIRED" || c.Source != a.Subject || p.Config.Source != a.Subject || c.Pool != p.Config.Pool {
		return c, p, model.Fail(403, "wrong-observer")
	}
	return c, p, nil
}

func Work(ctx context.Context, s *control.Service, a control.Identity, id string) (Assignment, error) {
	var out Assignment
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		c, p, err := bound(tx, a, id)
		if err != nil {
			return err
		}
		out = Assignment{Revisions: map[string]int64{}, Changed: map[string]int64{}, Weights: map[string]int64{}, Generation: generation(c), UID: p.UID, Pool: c.Pool, State: c.State, Intents: []Intent{}, Reserved: map[string]int64{}}
		var snap Snapshot
		if err := optional(tx, "compute/cluster/"+platform.Domain(a)+id, &snap); err != nil {
			return err
		}
		out.Pending = snap.Pending
		out.DrainPending = c.DrainPending
		if !snap.DeviceConflict {
			out.DeviceHash = snap.DeviceHash
		}
		for _, r := range snap.Releases {
			if len(r.Observed.PodHosts) > 0 {
				if out.PodHosts == nil {
					out.PodHosts = map[string]map[string]int64{}
				}
				out.PodHosts[r.Spec.ID] = r.Observed.PodHosts
			}
			out.Intents = append(out.Intents, r.Intent)
			out.Reserved[r.Spec.ID] = r.Reserved
			out.Revisions[r.Spec.ID] = r.Version
			out.Changed[r.Spec.ID] = r.Changed
			out.Weights[r.Spec.ID] = r.Weight
		}
		return nil
	})
	return out, err
}

type PermitPage struct {
	Items []Permit
	Next  string
}

func permitPage(ctx context.Context, s *control.Service, a control.Identity, after string) (PermitPage, error) {
	page := PermitPage{Items: []Permit{}}
	if a.Role != "operator" {
		return page, model.Fail(403, "forbidden")
	}
	prefix := "compute/permit/" + platform.Domain(a)
	if after != "" {
		if !model.ID.MatchString(after) {
			return page, model.Fail(400, "invalid-cursor")
		}
		after = prefix + after
	}
	const limit = 64
	keys, err := s.DB.Scan(ctx, prefix, after, limit+1)
	if err != nil {
		return page, err
	}
	if len(keys) > limit {
		keys = keys[:limit]
		page.Next = keys[limit-1][len(prefix):]
	}
	rows, err := store.Many[Permit](ctx, s.DB, "", keys)
	if err != nil {
		return page, err
	}
	for _, k := range keys {
		p, ok := rows[k]
		if !ok || k != prefix+p.Config.ID {
			return PermitPage{}, model.Fail(503, "incomplete-inventory")
		}
		page.Items = append(page.Items, p)
	}
	return page, nil
}
