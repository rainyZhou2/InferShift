package control

import (
	"context"
	"crypto/ed25519"
	"errors"
	"testing"
	"time"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/store"
)

type signerLink struct {
	issuer Dispatcher
	down   bool
}

func (s *signerLink) Execute(ctx context.Context, q Issuance) error {
	if s.down {
		return errors.New("issuer offline")
	}
	return s.issuer.Execute(ctx, q)
}

func separated(r *rig) (Dispatcher, *signerLink) {
	link := &signerLink{issuer: r.d}
	return Dispatcher{Service: r.Service, Endpoint: r.fleet, Signer: link, VerifyKey: r.d.Key.Public().(ed25519.PublicKey)}, link
}

func TestIndependentSigner(t *testing.T) {
	r, p := atomicSetup(t, nil)
	d, link := separated(r)
	ctx := t.Context()
	for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, a)
	}
	for _, change := range []func(*Issuance){
		func(q *Issuance) { q.Version++ }, func(q *Issuance) { q.Key = "other/chat-prod/" + p.ID },
		func(q *Issuance) { q.Commands = model.Hash("unapproved") }, func(q *Issuance) { q.Trust++ },
		func(q *Issuance) { q.Action = "renew" }, func(q *Issuance) { q.Action = "activate" },
	} {
		q := d.request(p, "issue")
		change(&q)
		if err := link.Execute(ctx, q); err == nil {
			t.Fatal("accepted invalid request", q)
		}
	}
	if _, err := d.loadGrants(ctx, p); !errors.Is(err, store.Missing) {
		t.Fatal("signed invalid request", err)
	}
	if err := d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	if err := link.Execute(ctx, d.request(p, "issue")); err == nil {
		t.Fatal("stale issuance")
	}
	p = r.load(t, "atomic")
	if p.State != "VERIFYING" {
		t.Fatal(p.State)
	}
	permit := atomicPermit(t, r, p)
	checkEvidence := func(permit *authority.Permit, action string) {
		v, err := r.Execution(ctx, user("auditor"), p.ID)
		if err != nil || v.IssuanceAudit == nil || v.PermitAudit == nil || v.IssuanceAudit.Action != "authorize" || v.PermitAudit.Action != action || v.PermitAudit.Evidence != model.Hash(*permit) {
			t.Fatal("execution audit mismatch", err, v.IssuanceAudit, v.PermitAudit)
		}
	}
	checkEvidence(permit, "activate")
	assertAtomicStart(t, r, p, permit, true)
	r.now = r.now.Add(time.Second)
	r.attest(t, p)
	if err := d.Monitor(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	renewed := atomicPermit(t, r, p)
	checkEvidence(renewed, "renew")
	if renewed.Until <= permit.Until {
		t.Fatal("no renewal")
	}
	link.down = true
	r.now = r.now.Add(time.Second)
	r.attest(t, p)
	if err := d.Monitor(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	p = r.load(t, "atomic")
	if p.State != "HOLD" || !p.Reserved || r.budget(t) == 0 {
		t.Fatal("lost authority not fenced", p.State)
	}
	if row, err := d.DB.Get(ctx, "atomic-live/"+p.key()); err != nil || row.Revision != 0 {
		t.Fatal("live permit survived hold", err)
	}
	r.now = r.now.Add(time.Duration(authority.LeaseSec) * time.Second)
	assertAtomicStart(t, r, p, renewed, false)
}

func TestSignerOfflineNeverFallsBack(t *testing.T) {
	r, p := atomicSetup(t, nil)
	d, link := separated(r)
	for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, a)
	}
	link.down = true
	if err := d.Deliver(t.Context(), p.key()); err != nil {
		t.Fatal(err)
	}
	held := r.load(t, "atomic")
	if held.State != "HOLD" || !held.Reserved || r.budget(t) == 0 {
		t.Fatal(held.State)
	}
	if _, err := d.loadGrants(t.Context(), p); !errors.Is(err, store.Missing) {
		t.Fatal("issued while offline", err)
	}
	link.down = false
	if err := d.Deliver(t.Context(), held.key()); err != nil {
		t.Fatal(err)
	}
	gs, err := d.loadGrants(t.Context(), held)
	if err != nil || len(gs) == 0 {
		t.Fatal(err)
	}
	for _, g := range gs {
		if !g.Verify(d.VerifyKey) || g.Limits[0].RPS != 0 {
			t.Fatal("invalid tightening")
		}
	}
}

func TestSignedSetChecksEverySlot(t *testing.T) {
	r, p := atomicSetup(t, nil)
	for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, a)
	}
	grants, err := r.d.authorize(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	pub := r.d.Key.Public().(ed25519.PublicKey)
	for len(grants) < 256 {
		grants = append(grants, grants...)
		p.Commands = append(p.Commands, p.Commands...)
	}
	if !r.signedCommands(pub, p.Commands, grants) {
		t.Fatal("valid set rejected")
	}
	for _, i := range []int{0, len(grants) / 2, len(grants) - 1} {
		sig := grants[i].Signature
		grants[i].Signature = ""
		if r.signedCommands(pub, p.Commands, grants) {
			t.Fatal("bad signature", i)
		}
		grants[i].Signature = sig
	}
	p.Commands[len(grants)-1].Trust++
	if r.signedCommands(pub, p.Commands, grants) {
		t.Fatal("different command accepted")
	}
}

// Stall exactly the permit CAS after the gateways have already prepared
// longer leases. The caller loses its deadline and cannot confirm HOLD either.
type stalledPublication struct {
	store.Backend
	key       string
	attempted bool
}

func (s *stalledPublication) Commit(ctx context.Context, rev map[string]int64, writes map[string][]byte) (bool, error) {
	if writes[s.key] != nil {
		s.attempted = true
		<-ctx.Done()
		return false, ctx.Err()
	}
	return s.Backend.Commit(ctx, rev, writes)
}

func TestRenewalDeadlineCannotReopenExpiredGroup(t *testing.T) {
	r, p := atomicSetup(t, nil)
	d, _ := separated(r)
	ctx := t.Context()
	for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, a)
	}
	if err := d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	p = r.load(t, "atomic")
	initial := atomicPermit(t, r, p)
	r.now = r.now.Add(time.Second)
	r.attest(t, p)
	stalled := &stalledPublication{Backend: r.DB, key: "atomic-live/" + p.key()}
	r.DB = stalled
	slow, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	if err := d.Monitor(slow, p.key()); !errors.Is(err, context.DeadlineExceeded) || !stalled.attempted {
		t.Fatal("missed publication deadline", err)
	}
	r.DB = stalled.Backend
	if got := atomicPermit(t, r, p); model.Hash(*got) != model.Hash(*initial) {
		t.Fatal("advanced despite timeout")
	}
	for _, cmd := range p.Commands {
		row, err := r.fleet.Read(ctx, cmd.Limits[0])
		if err != nil || row.LeaseUntil <= initial.Until {
			t.Fatal("did not prepare longer lease", row, err)
		}
	}
	assertExpiredPermit(t, r, p, initial)
	r.attest(t, p)
	if err := d.Monitor(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	held := r.load(t, "atomic")
	if held.State != "HOLD" || !held.Reserved || r.budget(t) == 0 {
		t.Fatal("expired group resurrected", held.State)
	}
	if e, err := r.DB.Get(ctx, stalled.key); err != nil || e.Revision != 0 {
		t.Fatal("stale permit after HOLD", err)
	}
}

func TestRenewalCannotReplaceTamperedPermit(t *testing.T) {
	r, p := atomicSetup(t, nil)
	d, _ := separated(r)
	for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, a)
	}
	ctx := t.Context()
	if err := d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	p = r.load(t, "atomic")
	bad := *atomicPermit(t, r, p)
	bad.Until--
	if !bad.Valid() {
		t.Fatal("expected well-formed permit")
	}
	if err := store.Update(ctx, r.DB, func(tx *store.Tx) error { tx.Put("atomic-live/"+p.key(), bad); return nil }); err != nil {
		t.Fatal(err)
	}
	r.now = r.now.Add(time.Second)
	r.attest(t, p)
	if err := d.Monitor(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	if held := r.load(t, "atomic"); held.State != "HOLD" || !held.Reserved {
		t.Fatal("replaced tampered permit", held.State)
	}
}

type awaitTargetRead struct {
	*fleet
	checked <-chan struct{}
}

func (a awaitTargetRead) Read(ctx context.Context, l model.Limit) (authority.Receipt, error) {
	select {
	case <-a.checked:
		return a.fleet.Read(ctx, l)
	case <-ctx.Done():
		return authority.Receipt{}, ctx.Err()
	}
}
func TestIssuerOverlapsValidationWithReadback(t *testing.T) {
	r, p := atomicSetup(t, nil)
	d, link := separated(r)
	for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, a)
	}
	if err := d.Deliver(t.Context(), p.key()); err != nil {
		t.Fatal(err)
	}
	p = r.load(t, "atomic")
	checked := make(chan struct{})
	r.ValidateTargets = func(*store.Tx, string, map[string]map[string]int64, int64) error {
		select {
		case <-checked:
		default:
			close(checked)
		}
		return nil
	}
	link.issuer.Endpoint = awaitTargetRead{r.fleet, checked}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := link.issuer.Execute(ctx, d.request(p, "renew")); err != nil {
		t.Fatal(err)
	}
}
