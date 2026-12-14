package notification

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"infershift/internal/model"
	"infershift/internal/store"
)

const migrationKey = "migration/notification-queue-v2"
const repairPrefix = "notification-repair/"

type checkpoint struct {
	After, Retry string
	Checked      int64
	Complete     bool
}
type MigrationMetrics struct {
	checked, complete, degraded, failures atomic.Int64
}

func (m *MigrationMetrics) WriteMetrics(w io.Writer) {
	fmt.Fprintf(w, "infershift_notification_index_checked %d\ninfershift_notification_index_complete %d\ninfershift_notification_index_degraded %d\ninfershift_notification_index_errors_total %d\n", m.checked.Load(), m.complete.Load(), m.degraded.Load(), m.failures.Load())
}

func (r Relay) migrateRow(ctx context.Context, key string, retry bool) error {
	repair := repairPrefix + strings.TrimPrefix(key, "outbox/")
	child, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	err := store.Update(child, r.db, func(tx *store.Tx) error {
		if retry {
			tx.Delete(repair)
		}
		var q pending
		if err := tx.Read(key, &q); errors.Is(err, store.Missing) {
			return nil
		} else if err != nil {
			return err
		}
		if q.Indexed {
			return nil
		}
		if len(q.Events) == 0 {
			return model.Fail(503, "empty-outbox")
		}
		if q.Blocked {
			e := q.Events[0]
			var row failedEvent
			if err := tx.Read("undelivered/"+e.Domain+retryID(e), &row); err != nil {
				return err
			}
			if row.At <= 0 || retryID(row.Event) != retryID(e) || row.Event.Alarm.ID != e.Alarm.ID {
				return model.Fail(503, "invalid-failure-receipt")
			}
			q.FailedAt = row.At
		}
		return persist(tx, strings.TrimPrefix(key, "outbox/"), pending{}, q)
	})
	if err == nil || retry {
		return ctx.Err()
	}
	return store.Update(ctx, r.db, func(tx *store.Tx) error {
		tx.Put(repair, model.Hash(key))
		return nil
	})
}

func (r Relay) migrationPage(ctx context.Context) (checkpoint, error) {
	old, err := store.Get[checkpoint](ctx, r.db, migrationKey)
	if err != nil && !errors.Is(err, store.Missing) {
		return old, err
	}
	next := old
	keys, err := r.db.Scan(ctx, "outbox/", old.After, 64)
	if err != nil {
		return old, err
	}
	rows, err := store.Many[pending](ctx, r.db, "", keys)
	if err != nil && ctx.Err() != nil {
		return old, ctx.Err()
	}
	for _, key := range keys {
		if !rows[key].Indexed {
			if err := r.migrateRow(ctx, key, false); err != nil {
				return old, err
			}
		}
		next.After = key
		next.Checked++
	}
	next.Complete = len(keys) < 64
	retries, err := r.db.Scan(ctx, repairPrefix, old.Retry, 8)
	if err != nil {
		return old, err
	}
	for _, key := range retries {
		if err := r.migrateRow(ctx, "outbox/"+strings.TrimPrefix(key, repairPrefix), true); err != nil {
			return old, err
		}
		next.Retry = key
	}
	if len(retries) < 8 {
		next.Retry = ""
	}
	if old == next {
		return next, nil
	}
	err = store.Update(ctx, r.db, func(tx *store.Tx) error {
		var cur checkpoint
		if err := tx.Read(migrationKey, &cur); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		if old != cur {
			next = cur
			return nil
		}
		tx.Put(migrationKey, next)
		return nil
	})
	return next, err
}

func (r Relay) Reindex(ctx context.Context) error {
	for {
		cp, err := r.migrationPage(ctx)
		if err != nil || cp.Complete {
			return err
		}
	}
}

func (r Relay) RunReindex(ctx context.Context, m *MigrationMetrics) {
	for ctx.Err() == nil {
		poll, cancel := context.WithTimeout(ctx, 10*time.Second)
		cp, err := r.migrationPage(poll)
		if err == nil {
			m.checked.Store(cp.Checked)
			m.complete.Store(0)
			if cp.Complete {
				m.complete.Store(1)
			}
			var rows []string
			rows, err = r.db.Scan(poll, repairPrefix, "", 1)
			m.degraded.Store(int64(len(rows)))
		}
		cancel()
		if err != nil && ctx.Err() == nil {
			m.degraded.Store(1)
			m.failures.Add(1)
			slog.Warn("notification index deferred", "error", err)
		}
		delay := 100 * time.Millisecond
		if err != nil || cp.Complete {
			delay = 15 * time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}
