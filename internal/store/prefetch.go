package store

import (
	"context"
	"maps"
	"slices"
	"strings"
)

// Batch a transaction's reads without replacing earlier observations. A
// generation row, read in the same snapshot and advanced by every mutation
// (including deletes), fences large read sets in the final etcd compare.
func (t *Tx) Prefetch(keys []string) error {
	return t.prefetch(keys, false)
}

// PrefetchEligibility permits only explicitly validated, monotone heartbeat
// refreshes between the snapshot and CAS. Never use it for counters, raw
// evidence exports or read-modify-write operations.
func (t *Tx) PrefetchEligibility(keys []string) error { return t.prefetch(keys, true) }

// KeepEligibility is for writers that have checked the old value and know
// the new sample only extends validity. An exact row CAS remains mandatory.
func (t *Tx) KeepEligibility(key string) {
	if t.read[key].Revision == 0 || t.writes[key] == nil || t.guarded[key] {
		return
	}
	if t.refresh == nil {
		t.refresh = map[string]bool{}
	}
	t.refresh[key] = true
}

func (t *Tx) prefetch(keys []string, eligibility bool) error {
	guard := func(k string) string {
		g := generation(k)
		if eligibility && g != "" {
			return "@eligible/" + g
		}
		return g
	}
	batch, ok := t.db.(batchReader)
	if !ok {
		return nil
	}
	wanted := map[string]bool{}
	for _, key := range keys {
		if _, ok := t.read[key]; ok {
			continue
		}
		if _, ok := t.writes[key]; !ok {
			wanted[key] = true
		}
	}
	if len(wanted) == 0 {
		return nil
	}
	all := slices.Collect(maps.Keys(wanted))
	guards := map[string]bool{}
	if _, ok := t.db.(generationStore); ok && len(all) > 32 {
		for _, key := range all {
			if g := guard(key); g != "" && !guards[g] {
				guards[g] = true
				all = append(all, g)
			}
		}
	}
	rows, err := batch.Batch(t.ctx, all)
	if err != nil {
		return err
	}
	for g := range guards {
		if prev, ok := t.read[g]; ok && prev.Revision != rows[g].Revision {
			return Conflict
		}
		t.read[g] = rows[g]
	}
	for k := range wanted {
		t.read[k] = rows[k]
		if len(guards) > 0 && guards[guard(k)] {
			if t.guarded == nil {
				t.guarded = map[string]bool{}
			}
			t.guarded[k] = true
		}
	}
	return nil
}

type generationStore interface {
	revision(context.Context, string) (int64, error)
}

// Only families written via Etcd.Commit and without autonomous lease expiry.
func generation(key string) string {
	for _, prefix := range []string{"binding/", "fleet/", "survey/", "compute/cluster/", "region-path/"} {
		if tail, ok := strings.CutPrefix(key, prefix); ok {
			n := 2
			if prefix == "region-path/" {
				n = 3
			}
			fields := strings.SplitN(tail, "/", n+1)
			if len(fields) > n {
				return "@epoch/" + prefix + strings.Join(fields[:n], "/")
			}
		}
	}
	return ""
}

// SameRevision checks both rows in the final CAS, without downloading a
// multi-megabyte plan to verify its small regional projection.
func (t *Tx) SameRevision(a, b string) error {
	for _, key := range []string{a, b} {
		if _, pending := t.writes[key]; pending {
			return Conflict
		}
		if _, ok := t.read[key]; !ok {
			var e Entry
			var err error
			if db, ok := t.db.(generationStore); ok {
				e.Revision, err = db.revision(t.ctx, key)
			} else {
				e, err = t.db.Get(t.ctx, key)
			}
			if err != nil {
				return err
			}
			t.read[key] = e
		}
		if t.read[key].Revision == 0 {
			return Missing
		}
	}
	if t.read[a].Revision != t.read[b].Revision {
		return Conflict
	}
	return nil
}
