package control

import (
	"slices"
	"testing"
	"time"

	"infershift/internal/model"
	"infershift/internal/store"
)

func TestLocalOutagePreservesOnlyExistingLeases(t *testing.T) {
	ctx := t.Context()
	r, p := atomicSetup(t, nil)
	first := p.Decision.Steps[0].Limits[0]
	readPaths := func() pathSet {
		t.Helper()
		rows, err := store.Get[pathSet](ctx, r.DB, "paths/"+p.key())
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	deny := func(v PathReport) {
		t.Helper()
		if err := r.ReportPaths(ctx, user("executor"), p.ID, v); err == nil {
			t.Fatal("accepted unproven outage", v)
		}
	}
	outage := readPaths()[first.Ingress]
	outage.Unavailable = []string{first.Route()}
	deny(outage)
	for _, action := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, action)
	}
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	p = r.load(t, "atomic")
	deny(outage)
	r.attest(t, p)
	healthy := readPaths()
	invalid := outage
	invalid.Serving = true
	deny(invalid)
	invalid = outage
	invalid.Unavailable = []string{"another/pool/chat"}
	deny(invalid)
	invalid.Unavailable = []string{first.Route(), first.Route()}
	deny(invalid)
	invalid = outage
	invalid.Targets = map[string]map[string]int64{first.Pool: {first.Pool: 2}}
	deny(invalid)
	before := atomicPermit(t, r, p)
	for range 6 {
		r.now = r.now.Add(5 * time.Second)
		r.heartbeat(t)
		for ingress, v := range healthy {
			v.At = r.now.Unix()
			if ingress == first.Ingress {
				v.Serving = false
				v.Unavailable = []string{first.Route()}
			}
			if err := r.ReportPaths(ctx, user("executor"), p.ID, v); err != nil {
				t.Fatal(err)
			}
		}
		if err := r.d.Monitor(ctx, p.key()); err != nil {
			t.Fatal(err)
		}
		if row := r.load(t, "atomic"); row.State != "VERIFYING" || row.Version != p.Version {
			t.Fatal("renewal changed authorization", row.State)
		}
	}
	after := atomicPermit(t, r, p)
	if after.Group != before.Group || after.Until <= before.Until || before.Until >= r.now.Unix() {
		t.Fatal("group did not renew")
	}
	a := user("executor")
	a.Subject = "front"
	v, err := r.Upstream(ctx, a, first.Ingress)
	if err != nil || !slices.Equal(v.Limits, p.Decision.Steps[0].Limits) || !slices.Equal(v.Unavailable, outage.Unavailable) || v.Group != after.Group {
		t.Fatal("unsafe live projection", v, err)
	}
	board, err := r.Readiness(ctx, user("operator"), "")
	if err != nil || len(board.Plans) != 1 || board.Plans[0].Serving || board.Plans[0].Covered != len(v.Limits)-1 {
		t.Fatal("reported complete coverage", board, err)
	}
	stale := healthy[first.Ingress]
	stale.At = r.now.Unix()
	deny(stale)
	req := p.requirements()
	w := Window{RequestID: model.NewID(), Digest: req.Digest, End: req.NextEnd, TTFT: 1, TPOT: 1, Mature: true, Healthy: true, Watermark: req.NextEnd, SourceDigest: model.Hash(req), Streams: []StreamRange{{Source: "client", Boot: "test", First: 1, Last: 1}}}
	for _, route := range req.Groups {
		w.Groups = append(w.Groups, Group{Route: route, Samples: req.MinSamples, Delivered: req.MinSamples, Joint: req.MinSamples, TTFT: 1, TPOT: 1})
		w.Samples += req.MinSamples
	}
	w.Delivered = w.Samples
	op, err := r.Observe(ctx, user("observer"), p.ID, w)
	if err != nil || op.State != "HOLD" || r.budget(t) == 0 {
		t.Fatal("partial coverage passed verification or released budget", op, err)
	}
}

func TestOutageCannotExtendStaleProofOrLoseAllRoutes(t *testing.T) {
	for _, stale := range []bool{false, true} {
		r, p := atomicSetup(t, nil)
		for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
			p = r.advance(t, p, a)
		}
		if err := r.d.Deliver(t.Context(), p.key()); err != nil {
			t.Fatal(err)
		}
		p = r.load(t, "atomic")
		r.attest(t, p)
		rows, err := store.Get[pathSet](t.Context(), r.DB, "paths/"+p.key())
		if err != nil {
			t.Fatal(err)
		}
		if stale {
			r.now = r.now.Add(time.Duration(PathTTL) * time.Second)
		}
		for _, v := range rows {
			v.At, v.Serving, v.Unavailable = r.now.Unix(), false, v.Routes
			if err := r.ReportPaths(t.Context(), user("executor"), p.ID, v); (err != nil) != stale {
				t.Fatal(stale, err)
			}
		}
		if err := r.d.Monitor(t.Context(), p.key()); err != nil {
			t.Fatal(err)
		}
		if row := r.load(t, "atomic"); row.State != "HOLD" || !row.Reserved {
			t.Fatal("stale or exhausted routes renewed", row.State)
		}
	}
}
