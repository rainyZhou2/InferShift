package control

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	client "go.etcd.io/etcd/client/v3"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

// Restrict only audit writes. All route, intent, signature and ledger writes
// remain available, so a split commit would be visible in the same database.
func auditFaultRig(t *testing.T, prefix string) (*rig, Plan, store.Etcd, store.Etcd) {
	t.Helper()
	bin := os.Getenv("ETCD_BIN")
	if bin == "" {
		t.Skip("ETCD_BIN required for audit persistence faults")
	}
	db := testutil.LocalEtcd(t, bin)("control").(store.Etcd)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	must := func(_ any, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	c := db.Client
	rootPassword, password := rand.Text(), rand.Text()
	must(c.UserAdd(ctx, "root", rootPassword))
	must(c.UserGrantRole(ctx, "root", "root"))
	must(c.UserAdd(ctx, "worker", password))
	must(c.RoleAdd(ctx, "worker"))
	start := db.Prefix + prefix
	end := client.GetPrefixRangeEnd(start)
	must(c.RoleGrantPermission(ctx, "worker", "/test/", start, client.PermissionType(client.PermReadWrite)))
	must(c.RoleGrantPermission(ctx, "worker", start, end, client.PermissionType(client.PermRead)))
	must(c.RoleGrantPermission(ctx, "worker", end, client.GetPrefixRangeEnd("/test/"), client.PermissionType(client.PermReadWrite)))
	must(c.UserGrantRole(ctx, "worker", "worker"))
	must(c.AuthEnable(ctx))
	connect := func(user, pass string) store.Etcd {
		t.Helper()
		conn, err := client.New(client.Config{Endpoints: c.Endpoints(), Username: user, Password: pass, DialTimeout: 3 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return store.Etcd{Client: conn, Prefix: db.Prefix}
	}
	full, restricted := connect("root", rootPassword), connect("worker", password)
	must(restricted.Client.Put(ctx, db.Prefix+"probe", "ok"))
	if _, err := restricted.Client.Put(ctx, start+"probe", "blocked"); !errors.Is(err, rpctypes.ErrPermissionDenied) {
		t.Fatal("audit write did not reach the configured denial", err)
	}
	r, p := atomicSetup(t, func(role string) store.Backend {
		return store.Etcd{Client: full.Client, Prefix: "/test/" + role + "/"}
	})
	return r, p, full, restricted
}

func TestGuardedAuditFailure(t *testing.T) {
	t.Run("issuance", testIssuanceAudit)
	t.Run("permit", testPermitAudit)
}

func testIssuanceAudit(t *testing.T) {
	r, p, full, restricted := auditFaultRig(t, "audit/")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	revision := func() int64 {
		t.Helper()
		resp, err := full.Client.Get(ctx, "/test/", client.WithPrefix(), client.WithCountOnly())
		if err != nil || resp.Count == 0 {
			t.Fatal("cannot read back control and ingress state", err)
		}
		return resp.Header.Revision
	}
	deny := func(action string, run func() error) {
		t.Helper()
		before := revision()
		r.DB = restricted
		err := run()
		r.DB = full
		if !errors.Is(err, rpctypes.ErrPermissionDenied) {
			t.Fatalf("%s did not surface the audit denial: %v", action, err)
		}
		if after := revision(); before != after {
			t.Errorf("%s partially committed despite audit denial, revision %d -> %d", action, before, after)
		}
	}
	p = r.advance(t, p, "APPROVE")
	for _, action := range []string{"RESERVE", "APPLY"} {
		request := transition(p, action)
		execute := func() error {
			_, err := r.Transition(ctx, user("executor"), p.ID, p.Version, request)
			return err
		}
		deny(action, execute)
		if _, err := r.TransitionResult(ctx, user("executor"), request.RequestID); !errors.Is(err, store.Missing) {
			t.Fatal("failed action returned a durable receipt", action, err)
		}
		if err := execute(); err != nil {
			t.Fatal("same request failed after restoring audit access", action, err)
		}
		p = r.load(t, "atomic")
	}
	if p.State != "APPLYING" || len(p.Commands) == 0 || !p.Reserved {
		t.Fatal("missing committed apply intent")
	}
	deny("authorize", func() error { return r.d.Deliver(ctx, p.key()) })
	if _, err := r.d.loadGrants(ctx, p); !errors.Is(err, store.Missing) {
		t.Error("durable signatures without issuance audit", err)
	}
	for _, cmd := range p.Commands {
		if _, err := r.fleet.Read(ctx, cmd.Limits[0]); !errors.Is(err, store.Missing) {
			t.Error("unaudited installation at", cmd.Audience, err)
		}
	}
	if t.Failed() {
		return
	}
	grants, err := r.d.authorize(ctx, p)
	if err != nil {
		t.Fatal("issuance did not recover", err)
	}
	key := "audit/@issuance/" + p.key() + "/" + p.Operation
	record, err := store.Get[Audit](ctx, full, key)
	if err != nil || record.Action != "authorize" || record.Plan != p.ID || record.Operation != p.Operation ||
		record.Digest != model.Hash(p.Decision) || record.Evidence != model.Hash(grants) {
		t.Fatal("issuance audit does not bind the authorized set", record, err)
	}
	keys := []string{key}
	for _, cmd := range p.Commands {
		keys = append(keys, "signed/"+cmd.ID)
	}
	rows, err := full.Batch(ctx, keys)
	if err != nil || len(rows) != len(keys) {
		t.Fatal("incomplete issuance", err)
	}
	for _, k := range keys[1:] {
		if rows[k].Revision != rows[key].Revision {
			t.Fatal("issuance and audit are not atomic", k)
		}
	}
	// A changed private key under the same key ID cannot rewrite the evidence.
	changed := r.d
	_, changed.Key, err = ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	before := revision()
	conflicting, err := changed.authorize(ctx, p)
	var fault *model.Fault
	if !errors.As(err, &fault) || fault.Code != "issuance-conflict" || len(conflicting) != 0 || revision() != before {
		t.Fatal("replaced a previously issued set under the same operation", err)
	}
	r.now = r.now.Add(time.Second)
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal("dispatch did not recover", err)
	}
	p = r.load(t, "atomic")
	if p.State != "VERIFYING" {
		t.Fatal("unexpected state after audit recovery", p.State)
	}
	if again, err := store.Get[Audit](ctx, full, key); err != nil || again != record {
		t.Fatal("changed issuance evidence on retry", err)
	}
	assertAtomicStart(t, r, p, atomicPermit(t, r, p), true)

	// A previously authorized tightening must still reach all gateways.
	held := r.advance(t, p, "HOLD")
	r.DB = restricted
	err = r.d.Deliver(ctx, held.key())
	r.DB = full
	if !errors.Is(err, rpctypes.ErrPermissionDenied) || r.budget(t) == 0 {
		t.Fatal("unconfirmed hold must retain its reservation", err)
	}
	for _, cmd := range held.Commands {
		row, err := r.fleet.Read(ctx, cmd.Limits[0])
		if err != nil || row.Limit != cmd.Limits[0] || row.Limit.RPS != 0 {
			t.Fatal("audit outage prevented protective tightening", cmd.Audience, err)
		}
	}
	if err := r.d.Deliver(ctx, held.key()); err != nil {
		t.Fatal("could not reconcile hold after recovery", err)
	}
}

func testPermitAudit(t *testing.T) {
	r, p, full, restricted := auditFaultRig(t, "audit/@permit/")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for _, action := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, action)
	}
	live := "atomic-live/" + p.key()
	prefix := "audit/@permit/" + p.key() + "/"
	r.DB = restricted
	if err := r.d.Deliver(ctx, p.key()); !errors.Is(err, rpctypes.ErrPermissionDenied) {
		t.Fatal("expected first publication to fail at the permit audit", err)
	}
	for _, k := range []string{live, "activation/" + p.key()} {
		if row, err := full.Get(ctx, k); err != nil || row.Revision != 0 {
			t.Fatal("partially published permit", k, err)
		}
	}
	if same := r.load(t, "atomic"); same.State != "APPLYING" || same.Version != p.Version || r.budget(t) == 0 {
		t.Fatal("lost a staged reservation")
	}
	assertAtomicStart(t, r, p, nil, false)
	r.DB = full
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	p = r.load(t, "atomic")
	check := func(action string, count int) *authority.Permit {
		t.Helper()
		permit := atomicPermit(t, r, p)
		key := prefix + strconv.FormatInt(permit.Until, 10)
		if keys, err := full.Scan(ctx, prefix, "", 10); err != nil || len(keys) != count {
			t.Fatal("unexpected permit audit count", keys, err)
		}
		record, err := store.Get[Audit](ctx, full, key)
		if err != nil || record.Action != action || record.Plan != p.ID || record.Operation != p.Operation ||
			record.Digest != permit.Plan || record.Evidence != model.Hash(permit) {
			t.Fatal("incorrect permit audit", record, err)
		}
		rows, err := full.Batch(ctx, []string{live, key})
		if err != nil || len(rows) != 2 || rows[key].Revision != rows[live].Revision {
			t.Fatal("permit and audit were committed separately", err)
		}
		return permit
	}
	initial := check("activate", 1)
	r.now = r.now.Add(time.Second)
	r.attest(t, p)
	for range 2 {
		if err := r.d.Monitor(ctx, p.key()); err != nil {
			t.Fatal(err)
		}
	}
	current := check("renew", 2)
	if current.Until <= initial.Until {
		t.Fatal("missing permit extension")
	}
	r.now = r.now.Add(time.Second)
	r.attest(t, p)
	r.DB = restricted
	if err := r.d.Monitor(ctx, p.key()); !errors.Is(err, rpctypes.ErrPermissionDenied) {
		t.Fatal("renewal ignored audit failure", err)
	}
	if after := check("renew", 2); *after != *current || r.budget(t) == 0 {
		t.Fatal("permit or reservation changed after failed renewal")
	}
	for _, cmd := range p.Commands {
		if row, err := r.fleet.Read(ctx, cmd.Limits[0]); err != nil || row.LeaseUntil <= current.Until {
			t.Fatal("expected a prepared lease beyond the last committed permit", err)
		}
	}
	assertExpiredPermit(t, r, p, current)
	held := r.advance(t, p, "HOLD")
	if err := r.d.Deliver(ctx, held.key()); err != nil || r.budget(t) == 0 {
		t.Fatal("permit audit blocked protective hold", err)
	}
}
