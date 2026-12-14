package gateway

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"infershift/internal/transport"
)

func batchFixture(t *testing.T, n int) (*Gateway, []authority.Grant, []model.Limit, []authority.Lease, Probe, ed25519.PrivateKey) {
	t.Helper()
	g, seed, permit, key := atomicFixture(t)
	g.DB = &testutil.Memory{}
	q := Probe{Plan: seed.Plan, Scope: seed.Scope, Trust: g.Trust, Permit: &permit, Serving: true}
	var grants []authority.Grant
	var limits []model.Limit
	var leases []authority.Lease
	for i := range n {
		l := seed.Limits[0]
		l.Pool = fmt.Sprintf("pool-%d", i)
		p := seed.Payload
		p.Limits = []model.Limit{l}
		p.ID = l.Pool
		g.Routes[l.Route()] = g.Routes[seed.Limits[0].Route()]
		a := p.Sign(key)
		grants = append(grants, a)
		limits = append(limits, l)
		leases = append(leases, authority.Lease{Ingress: g.Audience, Route: l.Route(), Digest: model.Hash(a), Group: permit.Group, Until: 107})
		q.Bindings = append(q.Bindings, Binding{Config: p.Config, Limit: l})
	}
	return g, grants, limits, leases, q, key
}

func TestBatchMTLSReceiptsAndLargeProbe(t *testing.T) {
	ctx := t.Context()
	g, grants, limits, leases, q, _ := batchFixture(t, 256)
	serve, client := testutil.LocalTLS(t)
	remote := Remote{Client: client("controller"), URLs: map[string]string{g.Audience: serve(g.Handler("spiffe://controller", "spiffe://router"))}}
	forbidden := Remote{Client: client("router"), URLs: remote.URLs}
	if _, err := forbidden.InstallBatch(ctx, grants[:2]); err == nil {
		t.Fatal("wrong role installed grants")
	}
	if _, err := remote.InstallBatch(ctx, grants[:33]); err == nil {
		t.Fatal("oversized batch")
	}
	if _, err := g.ReadBatch(ctx, nil); err == nil {
		t.Fatal("empty batch")
	}
	if _, err := g.RenewBatch(ctx, []authority.Lease{leases[0], leases[0]}); err == nil {
		t.Fatal("duplicate route")
	}
	mixed := slices.Clone(limits[:2])
	mixed[1].Ingress = "other"
	if _, err := remote.ReadBatch(ctx, mixed); err == nil {
		t.Fatal("mixed ingress")
	}
	for start := 0; start < len(grants); start += 32 {
		end := start + 32
		for range 2 {
			got, err := remote.InstallBatch(ctx, grants[start:end])
			if err != nil || len(got) != 32 {
				t.Fatal("install", err)
			}
			for i, r := range got {
				if !r.Matches(grants[start+i]) || r.Group != "" {
					t.Fatal(i, r)
				}
			}
		}
		for range 2 {
			got, err := remote.RenewBatch(ctx, leases[start:end])
			if err != nil || len(got) != 32 {
				t.Fatal("renew", err)
			}
			read, err := remote.ReadBatch(ctx, limits[start:end])
			if err != nil || !slices.Equal(read, got) {
				t.Fatal("readback", err)
			}
			for i, r := range read {
				if !r.Matches(grants[start+i]) || r.LeaseUntil != 107 || r.Group != q.Permit.Group {
					t.Fatal(i, r)
				}
			}
		}
	}
	if err := g.Check(ctx, q); err != nil {
		t.Fatal(err)
	}
	last := limits[len(limits)-1]
	if err := g.Handle(ctx, Event{Action: "FREEZE", Plan: q.Plan, RequestID: "freeze", Pool: last.Pool, Class: last.Class}); err != nil {
		t.Fatal(err)
	}
	if g.Check(ctx, q) == nil {
		t.Fatal("last route freeze ignored")
	}
	if _, err := remote.Read(ctx, last); err != nil {
		t.Fatal("single read unavailable", err)
	}
}

func TestBatchFailureDoesNotPublishPeersOrLoseFence(t *testing.T) {
	ctx := t.Context()
	g, grants, limits, leases, _, key := batchFixture(t, 3)
	bad := slices.Clone(grants)
	bad[1].Signature = bad[0].Signature
	if _, err := g.InstallBatch(ctx, bad); err == nil {
		t.Fatal("invalid signature")
	}
	if _, err := g.Read(ctx, limits[0]); !errors.Is(err, store.Missing) {
		t.Fatal("partial install", err)
	}
	if _, err := g.InstallBatch(ctx, grants[:2]); err != nil {
		t.Fatal(err)
	}
	leases[1].Digest = leases[0].Digest
	if _, err := g.RenewBatch(ctx, leases[:2]); err == nil {
		t.Fatal("wrong lease digest")
	}
	if got, err := g.Read(ctx, limits[0]); err != nil || got.Group != "" || got.LeaseUntil != 105 {
		t.Fatal("partial renewal", got, err)
	}
	bad = grants[1:]
	changed := bad[0].Payload
	changed.ID = "conflict"
	bad[0] = changed.Sign(key)
	if _, err := g.InstallBatch(ctx, bad); err == nil {
		t.Fatal("same version conflict")
	}
	if got, err := g.Read(ctx, limits[1]); err != nil || !got.Frozen {
		t.Fatal("lost fence", got, err)
	}
	if _, err := g.Read(ctx, limits[2]); !errors.Is(err, store.Missing) {
		t.Fatal("partial install", err)
	}
	g.Now = func() time.Time { return time.Unix(105, 0) }
	if _, err := g.RenewBatch(ctx, leases[:1]); err == nil {
		t.Fatal("reactivated expired lease")
	}
}

func TestBatchRemoteRejectsMissingAndReorderedReceipts(t *testing.T) {
	g, grants, limits, _, _, _ := batchFixture(t, 2)
	rows, err := g.InstallBatch(t.Context(), grants)
	if err != nil {
		t.Fatal(err)
	}
	serve, client := testutil.LocalTLS(t)
	for _, reply := range [][]authority.Receipt{rows[:1], {rows[1], rows[0]}} {
		url := serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { transport.JSON(w, 200, reply) }))
		remote := Remote{Client: client("controller"), URLs: map[string]string{g.Audience: url}}
		if _, err := remote.ReadBatch(t.Context(), limits); err == nil {
			t.Fatal("bad receipts accepted")
		}
	}
}
