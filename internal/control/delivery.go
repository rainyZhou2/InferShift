package control

import (
	"context"
	"crypto/ed25519"
	"errors"
	"sync"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/store"
)

type Endpoint interface {
	Install(context.Context, authority.Grant) (authority.Receipt, error)
	Read(context.Context, model.Limit) (authority.Receipt, error)
}

type Dispatcher struct {
	*Service
	Key       ed25519.PrivateKey
	Endpoint  Endpoint
	Signer    Signer
	VerifyKey ed25519.PublicKey
}

func (d Dispatcher) authorize(ctx context.Context, p Plan) ([]authority.Grant, error) {
	if len(d.Key) != ed25519.PrivateKeySize || len(p.Commands) == 0 {
		return nil, model.Fail(503, "signer-unavailable")
	}
	grants := make([]authority.Grant, len(p.Commands))
	err := store.Update(ctx, d.DB, func(tx *store.Tx) error {
		var current Plan
		if err := tx.Read("plans/"+p.key(), &current); err != nil {
			return err
		}
		if current.Version != p.Version || !p.Reserved {
			return store.Conflict
		}
		if p.State == "APPLYING" {
			if p.Expires-d.Now().Unix() < p.Policy.VerificationSec() {
				return model.Fail(409, "insufficient-window")
			}
			if err := d.fresh(tx, p); err != nil {
				return err
			}
		}
		var intents []authority.Payload
		if p.Request.AtomicShards {
			if err := tx.Read(p.intentsKey(), &intents); err != nil {
				return err
			}
			if len(intents) != len(p.Commands) || model.Hash(p.Commands) != model.Hash(current.Commands) {
				return model.Fail(409, "intent-conflict")
			}
		}
		if err := p.prefetchFences(tx); err != nil {
			return err
		}
		planDigest, resourceDigest := model.Hash(p.Decision), model.Hash(p.Charges)
		for i, cmd := range p.Commands {
			var intent authority.Payload
			if p.Request.AtomicShards {
				intent = intents[i]
			} else if err := tx.Read("intents/"+cmd.ID, &intent); err != nil {
				return err
			}
			if len(cmd.Limits) != 1 || p.State == "APPLYING" && cmd.Atomic != p.Decision.AtomicDigest || model.Hash(cmd) != model.Hash(intent) ||
				cmd.Trust != d.Trust ||
				cmd.KeyID != d.KeyID ||
				cmd.Issuer != d.Issuer ||
				cmd.Plan != planDigest ||
				cmd.Resources != resourceDigest {
				return model.Fail(409, "intent-conflict")
			}
			l := cmd.Limits[0]
			if (p.State == "APPLYING") != (l.RPS > 0) {
				return model.Fail(409, "action-conflict")
			}
			var f fence
			if err := tx.Read("fences/"+l.Route(), &f); err != nil {
				return err
			}
			if f.Owner != p.key() || f.Epoch != cmd.Epoch || f.Seq != cmd.Seq {
				return model.Fail(409, "epoch-conflict")
			}
			grants[i] = cmd.Sign(d.Key)
			if !indexedRegions(p) {
				tx.Put("signed/"+cmd.ID, grants[i])
			}
		}
		if indexedRegions(p) {
			tx.Put(p.signedKey(), grants)
		}
		// APPLY can have committed before audit storage became unavailable.
		// Fence positive issuance again without blocking protective zero limits.
		if p.State == "APPLYING" {
			key := "audit/@issuance/" + p.key() + "/" + p.Operation
			row := Audit{Time: d.Now().Unix(), Actor: "dispatcher", Action: "authorize", Plan: p.ID,
				State: p.State, Operation: p.Operation, Digest: planDigest, Evidence: model.Hash(grants)}
			var prior Audit
			if err := tx.Read(key, &prior); err == nil {
				row.Time = prior.Time
				if row != prior {
					return model.Fail(409, "issuance-conflict")
				}
			} else if !errors.Is(err, store.Missing) {
				return err
			}
			tx.Put(key, row)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return grants, nil
}

func (d Dispatcher) Deliver(ctx context.Context, key string) error {
	p, err := store.Get[Plan](ctx, d.DB, "plans/"+key)
	if err != nil {
		return err
	}
	if p.State != "APPLYING" && p.State != "HOLD" && p.State != "COMPENSATING" {
		return nil
	}
	grants, err := d.issue(ctx, p)
	if err != nil {
		if errors.Is(err, store.Conflict) {
			return err
		}
		return d.fail(ctx, p, "issuance-failed")
	}
	var applied []authority.Receipt
	if endpoint, ok := d.Endpoint.(batchEndpoint); ok && indexedRegions(p) {
		applied = dispatchBatches(ctx, endpoint, grants, "", 0)
	} else {
		applied = make([]authority.Receipt, len(grants))
		var group sync.WaitGroup
		workers := make(chan struct{}, 8)
		for i, g := range grants {
			workers <- struct{}{}
			group.Go(func() {
				defer func() { <-workers }()
				receipt, err := d.Endpoint.Install(ctx, g)
				if err != nil || !receipt.Matches(g) {
					return
				}
				observed, err := d.Endpoint.Read(ctx, g.Limits[0])
				if err == nil && observed.Matches(g) {
					applied[i] = observed
				}
			})
		}
		group.Wait()
	}
	drained := true
	for i, r := range applied {
		if !r.Matches(grants[i]) {
			return d.fail(ctx, p, "apply-unconfirmed")
		}
		drained = drained && r.Active == 0 && r.Drained
	}
	if p.State == "APPLYING" && d.StrictObservations {
		until := d.Now().Unix() + authority.LeaseSec
		if err := d.commitGroup(ctx, p, grants); err != nil {
			return d.fail(ctx, p, "group-unconfirmed")
		}
		applied, err = d.renew(ctx, p, grants, until)
		if err != nil {
			return d.fail(ctx, p, "activation-unconfirmed")
		}
	}
	if d.Signer != nil && p.State == "APPLYING" && p.Request.AtomicShards {
		return d.requestPublication(ctx, p, "activate")
	}
	return d.finishDelivery(ctx, p, grants, applied, drained)
}

func (d Dispatcher) finishDelivery(ctx context.Context, p Plan, grants []authority.Grant, applied []authority.Receipt, drained bool) error {
	key := p.key()
	return store.Update(ctx, d.DB, func(tx *store.Tx) error {
		var plan Plan
		if err := tx.Read("plans/"+key, &plan); err != nil {
			return err
		}
		if plan.Version != p.Version {
			return store.Conflict
		}
		readAt := d.Now().Unix()
		tx.Put("ingress-read/"+key, IngressRead{At: readAt, Rows: applied})
		digest := model.Hash(applied)
		tx.Put("readback/"+key+"/"+digest, applied)
		state := plan.State
		switch state {
		case "APPLYING":
			if plan.Expires-d.Now().Unix() < plan.Policy.VerificationSec() {
				return d.protect(tx, &plan, "insufficient-window")
			}
			if err := d.fresh(tx, plan); err != nil {
				return d.protect(tx, &plan, "stale-application")
			}
			if err := d.publishPermit(tx, plan, grants, applied); err != nil {
				return d.protect(tx, &plan, "atomic-publication-failed")
			}
			state = "VERIFYING"
			plan.Applied = readAt
		case "COMPENSATING":
			if !drained {
				return nil
			}
			if err := release(tx, &plan); err != nil {
				return err
			}
			state = "REVOKED"
		}
		tx.Delete("deliver/" + key)
		tx.Delete("stop/" + key)
		d.save(tx, &plan, state, "dispatcher", "readback", digest)
		return nil
	})
}

func (d Dispatcher) fail(ctx context.Context, p Plan, why string) error {
	return store.Update(ctx, d.DB, func(tx *store.Tx) error {
		var plan Plan
		if err := tx.Read("plans/"+p.key(), &plan); err != nil {
			return err
		}
		if plan.Version != p.Version {
			return store.Conflict
		}
		if plan.State == "HOLD" {
			return model.Fail(503, why)
		}
		return d.protect(tx, &plan, why)
	})
}

func (d Dispatcher) Monitor(ctx context.Context, key string) error {
	until := d.Now().Unix() + authority.LeaseSec
	p, err := d.watchedPlan(ctx, key)
	if err != nil || p.State != "VERIFYING" && p.State != "COMMITTED" {
		return err
	}
	grants, err := d.loadGrants(ctx, p)
	if err != nil && !errors.Is(err, store.Missing) {
		return err
	}
	if len(grants) == 0 || len(grants) != len(p.Commands) {
		return d.fail(ctx, p, "missing-signature")
	}
	for i, v := range grants {
		if !v.Payload.Equal(p.Commands[i]) {
			return d.fail(ctx, p, "missing-signature")
		}
	}
	if d.Signer != nil && !p.Request.AtomicShards {
		if err := d.Signer.Execute(ctx, d.request(p, "lease")); err != nil {
			return d.fail(ctx, p, "signer-unavailable")
		}
	}
	receipts, err := d.renew(ctx, p, grants, until)
	if err != nil {
		return d.fail(ctx, p, "gateway-drift")
	}
	if d.Signer != nil && p.Request.AtomicShards {
		return d.requestPublication(ctx, p, "renew")
	}
	return d.finishMonitor(ctx, p, grants, func() ([]authority.Receipt, error) { return receipts, nil })
}

func (d Dispatcher) finishMonitor(ctx context.Context, p Plan, grants []authority.Grant, readback func() ([]authority.Receipt, error)) error {
	key := p.key()
	return store.Update(ctx, d.DB, func(tx *store.Tx) error {
		var current Plan
		if err := tx.Read("plans/"+key, &current); err != nil {
			return err
		}
		if current.Version != p.Version {
			return nil
		}
		if current.Request.AtomicShards {
			if err := d.fresh(tx, current); err != nil {
				return d.protect(tx, &current, "atomic-renewal-stale")
			}
		}
		receipts, err := readback()
		if err != nil {
			return err
		}
		if current.Request.AtomicShards {
			if err := d.publishPermit(tx, current, grants, receipts); err != nil {
				return d.protect(tx, &current, "atomic-renewal-failed")
			}
		}
		tx.Put("ingress-read/"+key, IngressRead{At: d.Now().Unix(), Rows: receipts})
		return nil
	})
}
