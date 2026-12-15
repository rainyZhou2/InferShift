package edge

import (
	"net/http"
	"testing"
	"time"

	"infershift/internal/testutil"
)

func TestOutageExcludesWeightsAndFencesStalePeers(t *testing.T) {
	cfg := upstreamConfig()
	cfg.Sites["second"] = "https://second.test"
	db := &testutil.Memory{}
	now := int64(100)
	create := func() *Edge {
		e, err := New(cfg, db, round(func(r *http.Request) (*http.Response, error) {
			t.Fatalf("unexpected dispatch to %s", r.URL)
			return nil, nil
		}), func() time.Time { return time.Unix(now, 0) })
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	a, peer := create(), create()
	v := projection(now)
	second := v.Limits[0]
	second.Ingress, second.Pool = "second", "spare"
	v.Limits = append(v.Limits, second)
	if err := a.Install(v); err != nil {
		t.Fatal(err)
	}
	if err := peer.Install(v); err != nil {
		t.Fatal(err)
	}
	now++
	v.At, v.Until = now, now+8
	first := v.Limits[0].Route()
	for _, bad := range [][]string{{"alien/pool/chat"}, {first, first}, {second.Route(), first}} {
		v.Unavailable = bad
		if err := a.Install(v); err == nil {
			t.Fatal("accepted invalid withdrawal", bad)
		}
	}
	v.Unavailable = []string{first}
	if err := a.Install(v); err != nil || !a.Ready() || peer.Ready() {
		t.Fatal("old peer retained removed route", err)
	}
	v.Unavailable[0] = second.Route()
	for i := range uint64(10) {
		if active := a.active(); active.destination(i) != "second" || active.Unavailable[0] != first || len(active.Limits) != 2 {
			t.Fatal("changed grant or selected unavailable ingress", active)
		}
	}
	if w := post(peer, "stale", "{}", nil); w.Code != 503 {
		t.Fatal("stale dispatch", w.Code)
	}
	now++
	v.At, v.Until, v.Unavailable = now, now+8, nil
	if err := a.Install(v); err != nil || peer.Ready() || a.active().destination(0) != "gateway" {
		t.Fatal("unsafe recovery", err)
	}
	now++
	v.At, v.Until = now, now+8
	v.Unavailable = []string{first, second.Route()}
	if err := a.Install(v); err == nil || a.Ready() {
		t.Fatal("empty class retained routes")
	}
}
