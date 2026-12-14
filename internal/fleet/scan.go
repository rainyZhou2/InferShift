package fleet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"infershift/internal/store"
)

type ScanMetrics struct {
	last, oldest, failures atomic.Int64
}

func (m *ScanMetrics) WriteMetrics(w io.Writer, now int64) {
	overdue := int64(0)
	if at := m.oldest.Load(); at > 0 {
		overdue = max(0, now-at)
	}
	fmt.Fprintf(w, "infershift_fleet_scan_lag_seconds %d\ninfershift_fleet_scan_errors_total %d\ninfershift_fleet_last_scan_seconds %d\n", overdue, m.failures.Load(), m.last.Load())
}
func (m *ScanMetrics) Progressing(now int64) bool {
	last := m.last.Load()
	return last > 0 && last <= now && now-last < 20
}

func (s Service) Sweep(ctx context.Context) error {
	after := ""
	return s.sweep(ctx, &after)
}

func (s Service) sweep(ctx context.Context, after *string) error {
	return s.scan(ctx, after, &ScanMetrics{})
}

func (s Service) scan(ctx context.Context, after *string, m *ScanMetrics) error {
	var first error
	var oldest int64
	for {
		keys, err := s.DB.Scan(ctx, "fleet/", *after, 96)
		if err != nil {
			return err
		}
		deadlines, err := store.Many[int64](ctx, s.DB, "deadline/", keys)
		if err != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		for _, k := range keys {
			if err := ctx.Err(); err != nil {
				return err
			}
			due, indexed := deadlines[k]
			*after = k
			if indexed && (due == 0 || due > s.Now().Unix()) {
				continue
			}
			if err := s.assessDeadline(ctx, k); err != nil {
				if first == nil {
					first = err
				}
				if due == 0 {
					due = s.Now().Unix()
				}
				if oldest == 0 || due < oldest {
					oldest = due
				}
				m.failures.Add(1)
			}
		}
		m.last.Store(s.Now().Unix())
		if len(keys) < 96 {
			*after = ""
			m.oldest.Store(oldest)
			return first
		}
	}
}

func (s Service) assessDeadline(ctx context.Context, k string) error {
	check, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	return store.Update(check, s.DB, func(tx *store.Tx) error {
		var c Cluster
		if err := tx.Read(k, &c); errors.Is(err, store.Missing) {
			return nil
		} else if err != nil {
			return err
		}
		now := s.Now().Unix()
		if next := c.deadline(); next == 0 || next > now {
			tx.Put("deadline/"+k, next)
			return nil
		}
		domain := strings.TrimSuffix(strings.TrimPrefix(k, "fleet/"), c.ID)
		if err := s.assess(tx, domain, &c, now); err != nil {
			return err
		}
		c.save(tx, domain, now)
		return nil
	})
}

func (s Service) Run(ctx context.Context) { s.RunMonitored(ctx, &ScanMetrics{}) }
func (s Service) RunMonitored(ctx context.Context, m *ScanMetrics) {
	after := ""
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		poll, cancel := context.WithTimeout(ctx, 4*time.Second)
		err := s.scan(poll, &after, m)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Warn("fleet scan deferred", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
