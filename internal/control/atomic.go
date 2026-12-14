package control

import (
	"crypto/ed25519"
	"errors"
	"maps"
	"slices"
	"strconv"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
)

func (s *Service) supportsAtomic(b planner.Bundle) bool {
	return s.Guarded && s.StrictObservations && s.ValidateTargets != nil && b.Policy.Guarded && b.Policy.Observer != "" && len(b.Policy.Regional) >= 2 && (len(b.Snapshot.Sources) > 0 || b.Policy.AllowStatic)
}

func (s *Service) checkAtomic(tx *store.Tx, p Plan, snapshot *planner.Snapshot) error {
	if !p.Request.AtomicShards && p.Decision.AtomicDigest == "" {
		return nil
	}
	invalid := model.Fail(409, "atomic-manifest-conflict")
	if !s.StrictObservations || !p.Request.AtomicShards || p.Decision.AtomicDigest == "" || s.ValidateTargets == nil || p.Request.Mode != "Guarded" || p.Decision.PlanID != p.ID || p.Request.Policy != model.Hash(p.Policy) {
		return invalid
	}
	var proof planner.Evidence
	if err := tx.Read("proof/"+p.Domain+p.Decision.Proof, &proof); err != nil {
		return err
	}
	if !proof.CheckAtomic(p.Decision) || !maps.Equal(p.Charges, proof.Charges) || !maps.Equal(p.Config, proof.Config) || len(p.Ceilings) != len(p.Charges) {
		return invalid
	}
	for k := range p.Charges {
		if p.Ceilings[k] != proof.Capacity[k] {
			return invalid
		}
	}
	return checkAtomicBalances(tx, p, snapshot)
}

// The approved snapshot commits to the owning partition of each resource.
// A reassignment with the same numerical capacity must not inherit a prior
// decision or receive a refund belonging to another owner.
func checkAtomicBalances(tx *store.Tx, p Plan, snapshot *planner.Snapshot) error {
	if err := tx.Read("inputs/"+p.Domain+p.Request.Snapshot, snapshot); err != nil {
		return err
	}
	invalid := model.Fail(409, "atomic-ownership-conflict")
	if model.Hash(snapshot) != p.Request.Snapshot {
		return invalid
	}
	keys := make([]string, 0, len(p.Charges))
	for k := range p.Charges {
		keys = append(keys, "ledger/"+k)
	}
	if err := tx.Prefetch(keys); err != nil {
		return err
	}
	for _, k := range slices.Sorted(maps.Keys(p.Charges)) {
		var b planner.Budget
		if err := tx.Read("ledger/"+k, &b); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		if b.Partition != snapshot.Resources[k].Partition || b.Partition != "" && (b.Share < p.Ceilings[k] || b.Used > b.Share) || b.Used < 0 || p.Reserved && b.Used < p.Charges[k] {
			return invalid
		}
	}
	return nil
}

// Atomic intents are written as one immutable outbox row, in the transaction
// that fences every target. A stop replaces the command set with new IDs.
func (p Plan) intentsKey() string {
	return "atomic-intents/" + p.key() + "/" + p.Commands[0].ID
}
func (p Plan) writeIntents(tx *store.Tx) {
	if p.Request.AtomicShards {
		tx.Put(p.intentsKey(), p.Commands)
		return
	}
	for _, cmd := range p.Commands {
		tx.Put("intents/"+cmd.ID, cmd)
	}
}
func (p Plan) groupKey() string {
	if p.Request.AtomicShards && p.State == "APPLYING" {
		return "atomic-stage/" + p.key()
	}
	return "activation/" + p.key()
}

// Only the final CAS that publishes every installed readback may expose a
// signed permit. A staged grant, readback or renewed lease alone cannot serve.
func (d Dispatcher) publishPermit(tx *store.Tx, p Plan, grants []authority.Grant, rows []authority.Receipt) error {
	if !p.Request.AtomicShards {
		return nil
	}
	denied := model.Fail(409, "atomic-not-ready")
	if !d.StrictObservations || len(d.Key) != ed25519.PrivateKeySize || len(grants) == 0 || len(grants) != len(rows) || len(grants) != len(p.Commands) || len(p.Decision.Steps) == 0 || len(p.Decision.Steps[0].Limits) != len(grants) {
		return denied
	}
	var commit groupCommit
	if err := tx.Read(p.groupKey(), &commit); err != nil {
		return err
	}
	digest := model.Hash(commit)
	if digest != model.Hash(bundleCommit(p, grants)) {
		return denied
	}
	now := d.Now().Unix()
	until := min(p.Expires, now+authority.LeaseSec)
	if p.Applied > 0 {
		until = min(until, p.TelemetryUntil())
	}
	pub := d.Key.Public().(ed25519.PublicKey)
	if !d.signedCommands(pub, p.Commands, grants) {
		return denied
	}
	for i, g := range grants {
		r := rows[i]
		if g.Trust != d.Trust || g.Atomic != p.Decision.AtomicDigest || g.Plan != commit.Plan || g.Resources != commit.Resources || !g.RequireProof || g.LeaseUntil == 0 || !r.Matches(g) || r.Group != digest || r.Limit != p.Decision.Steps[0].Limits[i] || r.Drained {
			return denied
		}
		until = min(until, r.LeaseUntil)
	}
	now = d.Now().Unix()
	if until <= now {
		return denied
	}
	permit := authority.Permit{Group: digest, Plan: commit.Plan, Resources: commit.Resources, Atomic: p.Decision.AtomicDigest, Trust: d.Trust, Until: until}
	action := "activate"
	if p.State == "APPLYING" {
		tx.Put("activation/"+p.key(), commit)
		if indexedRegions(p) {
			tx.Put("regional-group/"+p.key(), digest)
		}
		tx.Delete(p.groupKey())
	} else {
		// The commit was read in this transaction and matched the entire
		// plan above. Reuse its digests, never an earlier permit or deadline.
		current, err := boundPermit(tx, p, now, digest, commit.Plan, commit.Resources)
		if err != nil {
			return err
		}
		if !current.Verify(pub) {
			return denied
		}
		if current.Until >= until {
			return nil
		}
		tx.BeforeCommit(func(*store.Tx) error {
			if d.Now().Unix() >= current.Until {
				return store.PermitExpired
			}
			return nil
		})
		action = "renew"
	}
	signed := permit.Sign(d.Key)
	tx.Put("atomic-live/"+p.key(), signed)
	// One record per increasing deadline, independent of route and retry count.
	tx.Put("audit/@permit/"+p.key()+"/"+strconv.FormatInt(until, 10), Audit{
		Time: now, Actor: "dispatcher", Action: action, Plan: p.ID, State: p.State,
		Operation: p.Operation, Digest: commit.Plan, Evidence: model.Hash(signed),
	})
	return nil
}

// ReadAtomicPermit is called while constructing the authenticated managed
// snapshot. The regional gateway independently verifies its signature.
func ReadAtomicPermit(tx *store.Tx, p Plan, now int64) (*authority.Permit, error) {
	if !p.Request.AtomicShards && p.Decision.AtomicDigest == "" {
		return nil, nil
	}
	var commit groupCommit
	if err := tx.Read("activation/"+p.key(), &commit); errors.Is(err, store.Missing) {
		return nil, model.Fail(409, "inactive-group")
	} else if err != nil {
		return nil, err
	}
	return boundPermit(tx, p, now, model.Hash(commit), model.Hash(p.Decision), model.Hash(p.Charges))
}

func boundPermit(tx *store.Tx, p Plan, now int64, group, plan, resources string) (*authority.Permit, error) {
	inactive := model.Fail(409, "inactive-group")
	if !p.Request.AtomicShards || !p.Reserved || !p.QuotaTracked || !slices.Contains([]string{"VERIFYING", "COMMITTED"}, p.State) || p.Applied <= 0 || p.Applied > now || p.TelemetryUntil() <= now || p.Expires <= now {
		return nil, inactive
	}
	var permit authority.Permit
	if err := tx.Read("atomic-live/"+p.key(), &permit); errors.Is(err, store.Missing) {
		return nil, inactive
	} else if err != nil {
		return nil, err
	}
	if !permit.Valid() || permit.Group != group || permit.Plan != plan || permit.Atomic != p.Decision.AtomicDigest || permit.Resources != resources || permit.Until <= now || permit.Until > min(p.Expires, p.TelemetryUntil()) || len(p.Commands) == 0 || permit.Trust != p.Commands[0].Trust {
		return nil, inactive
	}
	return &permit, nil
}
