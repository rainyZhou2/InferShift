package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"maps"
	"slices"
	"strings"

	client "go.etcd.io/etcd/client/v3"
)

// Physical page revisions are deliberately conservative row revisions. If
// another writer changes a neighbour between merge and publish the CAS loses.
// Co-locate all ranks for an ingress so Follow reads exactly one index page.
func page(key string) string {
	family, _, _ := strings.Cut(key, "/")
	switch family {
	case "managed":
		fields := strings.SplitN(key, "/", 5)
		if len(fields) < 5 {
			return ""
		}
		return fmt.Sprintf("@page/m%02d", crc32.ChecksumIEEE([]byte(strings.Join(fields[:4], "/")))%8)
	case "ledger", "fences":
		return fmt.Sprintf("@page/r%02d", crc32.ChecksumIEEE([]byte(key))%24)
	}
	return ""
}

type pageRows map[string]json.RawMessage

// An empty page and a missing previously published page must not both
// mean free capacity. Keep its independent checksum in the same revision.
func seal(p string) string     { return "@seal/" + p }
func pageHash(v []byte) []byte { return fmt.Appendf(nil, "%x", sha256.Sum256(v)) }
func checkedPage(data map[string]Entry, p string) (pageRows, error) {
	v, proof := data[p], data[seal(p)]
	rows := pageRows{}
	if v.Revision == 0 && proof.Revision == 0 {
		return rows, nil
	}
	if v.Revision != proof.Revision || !bytes.Equal(pageHash(v.Value), proof.Value) || json.Unmarshal(v.Value, &rows) != nil || rows == nil {
		return nil, damaged
	}
	return rows, nil
}

type pageSet struct {
	entries map[string]Entry
	pages   map[string]pageRows
	legacy  map[string]Entry
}

func (e Etcd) load(ctx context.Context, keys []string) (pageSet, error) {
	phys := make(map[string]bool)
	set := pageSet{pages: map[string]pageRows{}, legacy: map[string]Entry{}}
	for _, k := range keys {
		if p := page(k); p != "" {
			phys[p] = true
			phys[seal(p)] = true
			set.pages[p] = nil
		} else {
			phys[k] = true
		}
	}
	data, rev, err := e.rawBatch(ctx, slices.Collect(maps.Keys(phys)), 0)
	if err != nil {
		return set, err
	}
	set.entries = data
	for p := range set.pages {
		rows, err := checkedPage(data, p)
		if err != nil {
			return set, err
		}
		set.pages[p] = rows
	}
	// On a drained upgrade, legacy rows are immutable. The first write to
	// a row shadows its old value. A null member is a legacy tombstone.
	absent := map[string][]string{}
	for _, key := range keys {
		if p := page(key); p != "" && set.pages[p][key] == nil {
			family, _, _ := strings.Cut(key, "/")
			absent[family] = append(absent[family], key)
		}
	}
	for f, want := range absent {
		if len(want) > 96 {
			r, err := e.Client.Get(ctx, e.Prefix+f+"/", client.WithPrefix(), client.WithKeysOnly(), client.WithLimit(1), client.WithRev(rev))
			if err != nil {
				return set, err
			}
			if len(r.Kvs) == 0 {
				continue
			}
		}
		old, _, err := e.rawBatch(ctx, want, rev)
		if err != nil {
			return set, err
		}
		maps.Copy(set.legacy, old)
	}
	return set, nil
}

func (s pageSet) get(k string) Entry {
	p := page(k)
	if p == "" {
		return s.entries[k]
	}
	data, ok := s.pages[p][k]
	if !ok {
		return s.legacy[k]
	}
	if string(data) == "null" {
		return Entry{}
	}
	return Entry{Value: data, Revision: s.entries[p].Revision}
}

func (e Etcd) fold(ctx context.Context, reads map[string]int64, writes map[string][]byte) error {
	keys := map[string]bool{}
	for k := range reads {
		if page(k) != "" {
			keys[k] = true
		}
	}
	for k := range writes {
		if page(k) != "" {
			keys[k] = true
		}
	}
	if len(keys) == 0 {
		return nil
	}
	set, err := e.load(ctx, slices.Collect(maps.Keys(keys)))
	if err != nil {
		return err
	}
	// Check legacy shadows for deleted ranks in a single pinned batch.
	var removed []string
	for k, v := range writes {
		if v == nil && page(k) != "" {
			removed = append(removed, k)
		}
	}
	legacy, _, err := e.rawBatch(ctx, removed, 0)
	if err != nil {
		return err
	}
	dirty := map[string]bool{}
	for k := range keys {
		p := page(k)
		if rev, ok := reads[k]; ok && rev != set.get(k).Revision {
			return Conflict
		}
		delete(reads, k)
		reads[p] = set.entries[p].Revision
		reads[seal(p)] = set.entries[seal(p)].Revision
		if v, ok := writes[k]; ok {
			delete(writes, k)
			rows := set.pages[p]
			if v != nil {
				rows[k] = v
			} else if legacy[k].Revision == 0 {
				delete(rows, k)
			} else {
				rows[k] = json.RawMessage("null")
			}
			dirty[p] = true
		}
	}
	for p := range dirty {
		v, err := json.Marshal(set.pages[p])
		if err != nil {
			return err
		}
		writes[p] = v
		writes[seal(p)] = pageHash(v)
	}
	return nil
}

func (e Etcd) pageScan(ctx context.Context, prefix, after string, limit int) ([]string, error) {
	physical := []string{}
	if p := page(prefix); strings.HasPrefix(prefix, "managed/") && p != "" {
		physical = append(physical, p)
	} else {
		for i := 0; i < 24; i++ {
			physical = append(physical, fmt.Sprintf("@page/r%02d", i))
		}
		for i := 0; i < 8; i++ {
			physical = append(physical, fmt.Sprintf("@page/m%02d", i))
		}
	}
	withSeals := slices.Clone(physical)
	for _, p := range physical {
		withSeals = append(withSeals, seal(p))
	}
	data, rev, err := e.rawBatch(ctx, withSeals, 0)
	if err != nil {
		return nil, err
	}
	old, err := e.Client.Get(ctx, e.Prefix+prefix, client.WithRev(rev), client.WithPrefix(), client.WithKeysOnly())
	if err != nil {
		return nil, err
	}
	keys := map[string]bool{}
	for _, row := range old.Kvs {
		k := strings.TrimPrefix(string(row.Key), e.Prefix)
		if k > after {
			keys[k] = true
		}
	}
	for _, p := range physical {
		rows, err := checkedPage(data, p)
		if err != nil {
			return nil, err
		}
		for k, v := range rows {
			if k > after && strings.HasPrefix(k, prefix) {
				if string(v) == "null" {
					delete(keys, k)
				} else {
					keys[k] = true
				}
			}
		}
	}
	out := slices.Sorted(maps.Keys(keys))
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
