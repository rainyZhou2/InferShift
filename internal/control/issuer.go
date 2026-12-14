package control

import (
	"context"
	"crypto/ed25519"
	"errors"
	"runtime"
	"strings"
	"sync"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/store"
)

// Issuance identifies a committed set. The caller cannot submit bytes, a
// lease expiry, a grant, or a receipt for signing.
type Issuance struct {
	Action, Key, Commands, Issuer, KeyID string
	Version, Trust                       int64
}

type Signer interface {
	Execute(context.Context, Issuance) error
}

func (d Dispatcher) request(p Plan, action string) Issuance {
	return Issuance{Action: action, Key: p.key(), Commands: authority.CommandsDigest(p.Commands), Version: p.Version, Issuer: d.Issuer, KeyID: d.KeyID, Trust: d.Trust}
}

func (d Dispatcher) issue(ctx context.Context, p Plan) ([]authority.Grant, error) {
	if d.Signer == nil {
		return d.authorize(ctx, p)
	}
	if len(d.Key) != 0 || len(d.VerifyKey) != ed25519.PublicKeySize {
		return nil, model.Fail(503, "signer-configuration")
	}
	if err := d.Signer.Execute(ctx, d.request(p, "issue")); err != nil {
		return nil, err
	}
	// Load only signed rows that survived the issuer's audited CAS.
	grants, err := d.loadGrants(ctx, p)
	if err != nil {
		return nil, err
	}
	if len(grants) == 0 || len(grants) != len(p.Commands) {
		return nil, model.Fail(409, "missing-signature")
	}
	if !d.signedCommands(d.VerifyKey, p.Commands, grants) {
		return nil, model.Fail(409, "invalid-signature")
	}
	return grants, nil
}

func (d Dispatcher) requestPublication(ctx context.Context, p Plan, action string) error {
	if err := d.Signer.Execute(ctx, d.request(p, action)); err != nil {
		if errors.Is(err, store.Conflict) {
			return err
		}
		// Re-read the version before tightening. A lost response may follow a
		// successful atomic publication, which must not be replayed as a new plan.
		return d.fail(ctx, p, "signer-unconfirmed")
	}
	return nil
}

// Execute runs in the isolated issuer. The only source of signing input is
// the authoritative control store. Publication independently reads the
// gateways and signs inside the same CAS as the local issuance path.
func (d Dispatcher) Execute(ctx context.Context, q Issuance) error {
	invalid := model.Fail(409, "invalid-issuance")
	parts := strings.Split(q.Key, "/")
	if len(parts) != 3 || q.Version < 1 || q.Trust != d.Trust || q.Issuer != d.Issuer || q.KeyID != d.KeyID || !model.Digest.MatchString(q.Commands) {
		return invalid
	}
	for _, id := range parts {
		if !model.ID.MatchString(id) {
			return invalid
		}
	}
	if !d.StrictObservations || d.Signer != nil || len(d.Key) != ed25519.PrivateKeySize {
		return model.Fail(503, "signer-unavailable")
	}
	p, err := store.Get[Plan](ctx, d.DB, "plans/"+q.Key)
	if err != nil {
		return err
	}
	if p.Version != q.Version {
		return store.Conflict
	}
	if p.key() != q.Key || p.Request.Mode != "Guarded" || !p.Reserved || len(p.Decision.Steps) == 0 || len(p.Commands) == 0 || q.Commands != authority.CommandsDigest(p.Commands) {
		return invalid
	}
	active := p.State == "VERIFYING" || p.State == "COMMITTED"
	switch q.Action {
	case "issue":
		if p.State != "APPLYING" && p.State != "HOLD" && p.State != "COMPENSATING" {
			return invalid
		}
		_, err = d.authorize(ctx, p)
		return err
	case "lease":
		if !active || p.Request.AtomicShards {
			return invalid
		}
		for _, cmd := range p.Commands {
			if cmd.Trust != d.Trust || cmd.Issuer != d.Issuer || cmd.KeyID != d.KeyID {
				return invalid
			}
		}
		return store.Update(ctx, d.DB, func(tx *store.Tx) error {
			var current Plan
			if err := tx.Read("plans/"+q.Key, &current); err != nil {
				return err
			}
			if current.Version != q.Version {
				return store.Conflict
			}
			return d.fresh(tx, current)
		})
	case "activate":
		if p.State != "APPLYING" {
			return invalid
		}
	case "renew":
		if !active {
			return invalid
		}
	default:
		return invalid
	}
	if !d.Guarded || !p.Request.AtomicShards || d.Endpoint == nil {
		return invalid
	}
	grants, err := d.loadGrants(ctx, p)
	if err != nil {
		return err
	}
	if len(grants) != len(p.Commands) {
		return invalid
	}
	for i, g := range grants {
		if len(g.Limits) != 1 || !g.Payload.Equal(p.Commands[i]) {
			return invalid
		}
	}
	if q.Action == "activate" {
		rows, err := d.confirm(ctx, p, grants)
		if err != nil {
			return err
		}
		return d.finishDelivery(ctx, p, grants, rows, false)
	}
	// Gateways have already acknowledged the preparation. Do their
	// independent readback in parallel with control-store validation.
	// Only the caller owns the Tx. Join even on cancellation or conflict.
	readCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	var rows []authority.Receipt
	var readErr error
	wg.Go(func() { rows, readErr = d.confirm(readCtx, p, grants) })
	defer func() { cancel(); wg.Wait() }()
	return d.finishMonitor(ctx, p, grants, func() ([]authority.Receipt, error) {
		wg.Wait()
		return rows, readErr
	})
}

func (d Dispatcher) confirm(ctx context.Context, p Plan, grants []authority.Grant) ([]authority.Receipt, error) {
	group := model.Hash(bundleCommit(p, grants))
	var rows []authority.Receipt
	if ep, ok := d.Endpoint.(batchEndpoint); ok {
		rows = runBatches(ctx, ep, grants, group, d.Now().Unix()+1, signerRead)
	} else {
		for _, g := range grants {
			r, err := d.Endpoint.Read(ctx, g.Limits[0])
			if err != nil {
				return nil, err
			}
			rows = append(rows, r)
		}
	}
	for i, row := range rows {
		if !row.Matches(grants[i]) || row.Group != group || row.LeaseUntil <= d.Now().Unix() || row.Drained {
			return nil, model.Fail(409, "signer-readback-missing")
		}
	}
	return rows, nil
}

// Check every command in order within its stripe. The caller may only
// publish after all workers have joined and every signature is valid.
func (s *Service) signedCommands(key ed25519.PublicKey, commands []authority.Payload, grants []authority.Grant) bool {
	if len(grants) == 0 || len(grants) != len(commands) {
		return false
	}
	n := min(4, runtime.GOMAXPROCS(0), 1+(len(grants)-1)/64)
	check := func(first int) bool {
		for i := first; i < len(grants); i += n {
			g := grants[i]
			if !g.Payload.Equal(commands[i]) || !s.grantVerifier.Verify(key, g) {
				return false
			}
		}
		return true
	}
	if n == 1 {
		return check(0)
	}
	var wg sync.WaitGroup
	var ok [4]bool
	for i := range n {
		wg.Go(func() { ok[i] = check(i) })
	}
	wg.Wait()
	for _, valid := range ok[:n] {
		if !valid {
			return false
		}
	}
	return true
}
