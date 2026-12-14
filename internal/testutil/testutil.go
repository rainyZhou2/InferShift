package testutil

import (
	"context"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
)

type Memory struct {
	mu       sync.Mutex
	values   map[string]store.Entry
	revision int64
}

func (m *Memory) Get(ctx context.Context, key string) (store.Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.values[key], ctx.Err()
}

func (m *Memory) Scan(ctx context.Context, prefix, after string, n int) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var keys []string
	for k := range m.values {
		if strings.HasPrefix(k, prefix) && k > after {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys[:min(len(keys), n)], ctx.Err()
}

func (m *Memory) Commit(ctx context.Context, r map[string]int64, w map[string][]byte) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if m.values == nil {
		m.values = map[string]store.Entry{}
	}
	for k, v := range r {
		if m.values[k].Revision != v {
			return false, nil
		}
	}
	m.revision++
	for k, v := range w {
		if v == nil {
			delete(m.values, k)
		} else {
			m.values[k] = store.Entry{Value: v, Revision: m.revision}
		}
	}
	return true, nil
}

func Fixture(t testing.TB) (planner.Bundle, model.Evaluation) {
	t.Helper()
	var b planner.Bundle
	var e model.Evaluation
	for k, v := range map[string]any{"bundle": &b, "evaluation": &e} {
		raw, err := os.ReadFile("../../examples/control/" + k + ".json")
		if err != nil {
			t.Fatal(err)
		}
		if err := model.Decode(raw, v); err != nil {
			t.Fatal(k, err)
		}
	}
	if !b.Binds(e) {
		t.Fatal("fixture hashes")
	}
	return b, e
}

func Bind(b planner.Bundle, e model.Evaluation) model.Evaluation {
	e.Scope = b.Scope
	e.Snapshot = model.Hash(b.Snapshot)
	e.Policy = model.Hash(b.Policy)
	e.Calibration = model.Hash(b.Calibration)
	return e
}
