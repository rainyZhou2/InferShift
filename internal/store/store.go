package store

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"time"
)

var (
	Conflict = errors.New("transaction conflict")
	Missing  = errors.New("missing key")
)

type Entry struct {
	Value    []byte
	Revision int64
}

type Backend interface {
	Get(context.Context, string) (Entry, error)
	Scan(context.Context, string, string, int) ([]string, error)
	Commit(context.Context, map[string]int64, map[string][]byte) (bool, error)
}

type Tx struct {
	ctx     context.Context
	db      Backend
	read    map[string]Entry
	writes  map[string][]byte
	before  []func(*Tx) error
	guarded map[string]bool
	refresh map[string]bool
}

func (t *Tx) Read(key string, dst any) error {
	val, ok := t.writes[key]
	if !ok {
		entry, ok := t.read[key]
		if !ok || entry.Revision > 0 && entry.Value == nil {
			previous := entry.Revision
			var err error
			entry, err = t.db.Get(t.ctx, key)
			if err != nil {
				return err
			}
			if previous != 0 && previous != entry.Revision {
				return Conflict
			}
			t.read[key] = entry
		}
		val = entry.Value
	}
	if val == nil {
		return Missing
	}
	return json.Unmarshal(val, dst)
}

func (t *Tx) AnyAfterMarker(prefix, marker string) (bool, error) {
	var marked bool
	if err := t.Read(marker, &marked); err != nil && !errors.Is(err, Missing) {
		return false, err
	}
	if marked {
		return true, nil
	}
	keys, err := t.db.Scan(t.ctx, prefix, "", 1)
	return len(keys) > 0, err
}
func (t *Tx) Put(key string, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	delete(t.refresh, key)
	t.writes[key] = data
}

func (t *Tx) Delete(key string) { delete(t.refresh, key); t.writes[key] = nil }

func Get[T any](ctx context.Context, db Backend, key string) (T, error) {
	var v T
	e, err := db.Get(ctx, key)
	if err != nil {
		return v, err
	}
	if e.Revision == 0 {
		return v, Missing
	}
	err = json.Unmarshal(e.Value, &v)
	return v, err
}

type guardKey struct{}

func Guarded(ctx context.Context, check func(*Tx) error) context.Context {
	return context.WithValue(ctx, guardKey{}, check)
}

// The callback may run again after a lost CAS and must have no external effects.
func Update(ctx context.Context, db Backend, fn func(*Tx) error) error {
	for i := 0; i < 12; i++ {
		tx := &Tx{ctx: ctx, db: db, read: map[string]Entry{}, writes: map[string][]byte{}}
		if guard, ok := ctx.Value(guardKey{}).(func(*Tx) error); ok {
			if err := guard(tx); err != nil {
				return err
			}
		}
		outcome := fn(tx)
		if outcome != nil {
			tx.writes = nil
		}
		// A rejection based on separate reads must also belong to one revision.
		if len(tx.writes) == 0 && len(tx.read) < 2 {
			return outcome
		}
		if len(tx.writes) > 0 {
			if err := tx.checkCommit(); err != nil {
				return err
			}
		}
		rev := make(map[string]int64, len(tx.read))
		for k, v := range tx.read {
			if !tx.guarded[k] {
				rev[k] = v.Revision
			}
		}
		var ok bool
		var err error
		if backend, supports := db.(interface {
			commit(context.Context, map[string]int64, map[string][]byte, map[string]bool) (bool, error)
		}); supports && len(tx.refresh) > 0 {
			ok, err = backend.commit(ctx, rev, tx.writes, tx.refresh)
		} else {
			ok, err = db.Commit(ctx, rev, tx.writes)
		}
		if err != nil {
			return err
		}
		if ok {
			return outcome
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(rand.IntN(1<<min(i, 6))+1) * time.Millisecond):
		}
	}
	return Conflict
}

type batchReader interface {
	Batch(context.Context, []string) (map[string]Entry, error)
}

func Many[T any](ctx context.Context, db Backend, prefix string, keys []string) (map[string]T, error) {
	out := make(map[string]T)
	if batch, ok := db.(batchReader); ok {
		full := make([]string, len(keys))
		for i, k := range keys {
			full[i] = prefix + k
		}
		entries, err := batch.Batch(ctx, full)
		if err != nil {
			return nil, err
		}
		for k, v := range entries {
			var t T
			if err := json.Unmarshal(v.Value, &t); err != nil {
				return nil, err
			}
			out[k[len(prefix):]] = t
		}
		return out, nil
	}
	for _, k := range keys {
		v, err := Get[T](ctx, db, prefix+k)
		if errors.Is(err, Missing) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, nil
}
