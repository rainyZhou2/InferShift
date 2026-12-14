package control

import (
	"testing"
	"time"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/store"
)

func (r *rig) renewWindow(t *testing.T, p Plan) {
	t.Helper()
	for range 6 {
		r.now = r.now.Add(5 * time.Second)
		r.heartbeat(t)
		r.attest(t, p)
		if err := r.d.Monitor(t.Context(), p.key()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestServingRequiresCurrentReceiptsAndPermit(t *testing.T) {
	r, p := atomicSetup(t, nil)
	ctx := t.Context()
	for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, a)
	}
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	p = r.load(t, "atomic")
	observe := func(number int64) {
		req := p.requirements()
		w := Window{RequestID: model.NewID(), Digest: req.Digest, End: req.NextEnd, TTFT: 1, TPOT: 1, Mature: true, Healthy: true, Watermark: req.NextEnd, SourceDigest: model.Hash(req), Streams: []StreamRange{{Source: "client", Boot: "test", First: number, Last: number}}}
		for _, route := range req.Groups {
			w.Groups = append(w.Groups, Group{Route: route, Samples: req.MinSamples, Delivered: req.MinSamples, Joint: req.MinSamples, TTFT: 1, TPOT: 1})
			w.Samples += req.MinSamples
		}
		w.Delivered = w.Samples
		if _, err := r.Observe(ctx, user("observer"), p.ID, w); err != nil {
			t.Fatal(err)
		}
		p = r.load(t, "atomic")
	}
	for number := int64(1); number <= 3; number++ {
		r.renewWindow(t, p)
		observe(number)
	}
	now := r.now.Unix()
	if err := store.Update(ctx, r.DB, func(tx *store.Tx) error {
		for _, k := range []string{"plan", "flow", "schedule", "stop", "deliver", "watch"} {
			tx.Put("workers/"+k, map[string]int64{"active": now + 20})
			tx.Put("worker-scan/"+k, map[string]int64{"active": now})
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	check := func(want bool) {
		t.Helper()
		board, err := r.Readiness(ctx, user("operator"), "")
		if err != nil || !board.JobsReady || len(board.Plans) != 1 || board.Plans[0].Serving != want {
			t.Fatalf("serving want %t: %+v %v", want, board, err)
		}
		a := user("executor")
		a.Subject = "front"
		if live, err := r.Upstream(ctx, a, "gw-b"); (err == nil) != want || want && live.Until != board.Plans[0].VerifiedUntil {
			t.Fatalf("upstream want %t, got %v", want, err)
		}
	}
	check(true)
	key := "ingress-read/" + p.key()
	seen, err := store.Get[IngressRead](ctx, r.DB, key)
	if err != nil {
		t.Fatal(err)
	}
	for _, drained := range []bool{true, false} {
		seen.Rows[1].Drained = drained
		if err := store.Update(ctx, r.DB, func(tx *store.Tx) error { tx.Put(key, seen); return nil }); err != nil {
			t.Fatal(err)
		}
		check(!drained)
		view, err := r.Execution(ctx, user("sre"), p.ID)
		if err != nil || len(view.Entries) != 2 || (view.Entries[1].Status == "LEASED") == drained {
			t.Fatalf("inconsistent readback: %v %v", view.Entries, err)
		}
	}
	permitKey := "atomic-live/" + p.key()
	permit, err := store.Get[authority.Permit](ctx, r.DB, permitKey)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range map[string]any{key: seen, permitKey: permit} {
		if err := store.Update(ctx, r.DB, func(tx *store.Tx) error { tx.Delete(k); return nil }); err != nil {
			t.Fatal(err)
		}
		check(false)
		if err := store.Update(ctx, r.DB, func(tx *store.Tx) error { tx.Put(k, v); return nil }); err != nil {
			t.Fatal(err)
		}
		check(true)
	}
	r.now = r.now.Add(8 * time.Second)
	r.attest(t, p)
	check(false)
	r.now = r.now.Add(22 * time.Second)
	r.heartbeat(t)
	r.attest(t, p)
	observe(4)
	if p.State != "HOLD" {
		t.Fatalf("healthy window masked expired authorization: %s", p.State)
	}
	if r.budget(t) == 0 {
		t.Fatal("expiry released the allocation")
	}
}
