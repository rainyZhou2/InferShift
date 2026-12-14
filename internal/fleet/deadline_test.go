package fleet

import (
	"infershift/internal/store"
	"infershift/internal/testutil"
	"testing"
	"time"
)

func TestMigrationBuildsDeadlineAndDetectsMissingHeartbeat(t *testing.T) {
	m := &testutil.Memory{}
	now := int64(1000)
	s := Service{DB: m, Now: func() time.Time { return time.Unix(now, 0) }}
	key := "fleet/" + admin.Domain + "east"
	c := Cluster{Config: register().Config, Rules: register().Rules, State: "ACTIVE", History: []Sample{{At: now, Healthy: true, GPUs: 1}}}
	ctx := t.Context()
	check(t, store.Update(ctx, m, func(tx *store.Tx) error { tx.Put(key, c); return nil }), "")
	check(t, s.Sweep(ctx), "")
	due, err := store.Get[int64](ctx, m, "deadline/"+key)
	if err != nil || due != now+Freshness {
		t.Fatal(due, err)
	}
	now += Freshness
	check(t, s.Sweep(ctx), "")
	due, err = store.Get[int64](ctx, m, "deadline/"+key)
	if err != nil || due != 0 {
		t.Fatal(due, err)
	}
	c, err = store.Get[Cluster](ctx, m, key)
	if err != nil || len(c.Alarms) != 1 || c.Alarms[0].Kind != "OFFLINE" {
		t.Fatal(c, err)
	}
}
