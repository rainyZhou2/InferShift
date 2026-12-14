package testutil

import (
	"cmp"
	"context"
	"infershift/internal/store"
	"slices"
	"strings"
	"time"
)

func (m *Memory) Head(ctx context.Context, _ string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.revision, ctx.Err()
}
func (m *Memory) Follow(ctx context.Context, prefix string, after int64, emit func(store.Change) error) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		byRev := map[int64][]string{}
		m.mu.Lock()
		for k, e := range m.values {
			if e.Revision > after && strings.HasPrefix(k, prefix) {
				byRev[e.Revision] = append(byRev[e.Revision], strings.TrimPrefix(k, prefix))
			}
		}
		m.mu.Unlock()
		changes := make([]store.Change, 0, len(byRev))
		for rev, keys := range byRev {
			changes = append(changes, store.Change{Revision: rev, Keys: keys})
		}
		slices.SortFunc(changes, func(a, b store.Change) int { return cmp.Compare(a.Revision, b.Revision) })
		for _, v := range changes {
			if err := emit(v); err != nil {
				return err
			}
			after = v.Revision
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
