package compute

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

type queryCounts struct {
	*testutil.Memory
	scans, reads, batches, largest int
}

func (db *queryCounts) Scan(ctx context.Context, prefix, after string, n int) ([]string, error) {
	db.scans++
	return db.Memory.Scan(ctx, prefix, after, n)
}

func (db *queryCounts) Batch(ctx context.Context, keys []string) (map[string]store.Entry, error) {
	db.batches++
	db.reads += len(keys)
	db.largest = max(db.largest, len(keys))
	rows := map[string]store.Entry{}
	for _, key := range keys {
		e, err := db.Memory.Get(ctx, key)
		if err != nil {
			return nil, err
		}
		if e.Revision > 0 {
			rows[key] = e
		}
	}
	return rows, nil
}

func poolFixture(t testing.TB, n int) (*control.Service, *queryCounts, []string) {
	t.Helper()
	now := int64(100)
	s := service(&now)
	db := &queryCounts{Memory: &testutil.Memory{}}
	s.DB = db
	pools := []string{}
	for i := range n {
		pool := fmt.Sprintf("p-%03d", i)
		id := fmt.Sprintf("c-%03d", i)
		pools = append(pools, pool)
		c := fleet.Cluster{Config: fleet.Config{ID: id, Pool: pool, Source: "agent", Region: "region"}, State: "ACTIVE", Generation: 2, History: []fleet.Sample{{At: 100, Healthy: true, GPUs: 1}}}
		intent := Intent{Spec: Spec{ID: "d-" + id, Cluster: id, Version: "v1", Model: "chat", Stage: "unified", Parallel: 1, Replicas: 1, SKU: "A100"}, Pool: pool, Generation: 1, Artifact: Artifact{Engine: "vllm"}}
		r := Release{Intent: intent, Version: 2, Weight: 100, Reserved: 1, State: "READY", HealthySince: 100, Observed: Readback{ID: intent.Spec.ID, Digest: intent.Digest(), Generation: 1, Actual: 1, Ready: 1, Measured: true, Warm: true}}
		snap := Snapshot{Cluster: id, Generation: 2, At: 100, DeviceUntil: 145, GPUs: 1, Source: "agent", Releases: []Release{r}, Hardware: []Hardware{{SKU: "A100", GPUs: 1, Reserved: 1, MemoryMiB: 80000, Bins: []int64{1}}}}
		if err := store.Update(t.Context(), db, func(tx *store.Tx) error {
			tx.Put("fleet/"+scope+id, c)
			tx.Put("binding/"+scope+pool, fleet.Binding{ID: id, Enabled: true, Seen: 100})
			tx.Put("compute/cluster/"+scope+id, snap)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return s, db, pools
}

func TestLivePoolsBatchAndEquivalence(t *testing.T) {
	s, db, pools := poolFixture(t, 64)
	ctx := t.Context()
	got, err := LivePools(ctx, s, scope, append(slices.Clone(pools[:17]), "p-000", "missing"))
	check(t, err)
	if db.scans != 0 || db.largest > 16 || db.batches != 6 || db.reads > 54 || len(got) != 17 {
		t.Fatal(db.scans, db.largest, db.batches, db.reads, len(got))
	}
	all, err := Live(ctx, s, scope)
	check(t, err)
	if len(all) != 64 || !slices.Equal(got, all[:17]) {
		t.Fatal("mismatched subset", got)
	}
	check(t, store.Update(ctx, s.DB, func(tx *store.Tx) error {
		for i := range 8 {
			key := fmt.Sprintf("compute/cluster/%sc-%03d", scope, i)
			var snap Snapshot
			if err := tx.Read(key, &snap); err != nil {
				return err
			}
			switch i {
			case 0:
				snap.DeviceUntil = 99
			case 1:
				snap.Releases[0].Weight = 0
			case 2:
				snap.Releases[0].Observed.Issue = "warmup-unconfirmed"
			case 3:
				snap.Releases[0].Frozen = true
			case 4:
				snap.Hardware[0].Reserved = 2
			case 5:
				snap.Generation = 1
			case 6:
				snap.Releases[0].Reserved = 0
			case 7:
				snap.Releases[0].State = "HOLD"
			}
			tx.Put(key, snap)
		}
		tx.Put("binding/"+scope+"p-008", fleet.Binding{ID: "c-009", Enabled: true, Seen: 100})
		return nil
	}))
	got, err = LivePools(ctx, s, scope, pools[:9])
	check(t, err)
	if len(got) != 0 {
		t.Fatal("unsafe target", got)
	}
}

func BenchmarkLivePools(b *testing.B) {
	s, db, pools := poolFixture(b, 128)
	for _, path := range []string{"scan-all", "bound-16"} {
		b.Run(path, func(b *testing.B) {
			start, batches, scans := db.reads, db.batches, db.scans
			samples := make([]int64, 0, 4096)
			b.ReportAllocs()
			for b.Loop() {
				t := time.Now()
				var targets []platform.Target
				var err error
				if path == "scan-all" {
					targets, err = Live(b.Context(), s, scope)
					targets = slices.DeleteFunc(targets, func(t platform.Target) bool { return !slices.Contains(pools[:16], t.Pool) })
				} else {
					targets, err = LivePools(b.Context(), s, scope, pools[:16])
				}
				if len(samples) < cap(samples) {
					samples = append(samples, time.Since(t).Microseconds())
				}
				if err != nil || len(targets) != 16 {
					b.Fatal(err, len(targets))
				}
			}
			slices.Sort(samples)
			b.ReportMetric(float64(samples[(len(samples)-1)*95/100]), "p95-us")
			b.ReportMetric(float64(samples[(len(samples)-1)*99/100]), "p99-us")
			b.ReportMetric(float64(db.batches-batches)/float64(b.N), "batches/op")
			b.ReportMetric(float64(db.scans-scans)/float64(b.N), "scans/op")
			b.ReportMetric(float64(db.reads-start)/float64(b.N), "keys/op")
		})
	}
}
