package control

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"infershift/internal/store"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

type QueueMetrics struct {
	queues sync.Map
}
type queueSample struct {
	rebuilds, updated                                      atomic.Uint64
	oldest, takeover                                       atomic.Int64
	scanned, selected, failed, conflicts, claimed, elapsed atomic.Uint64
	lastScan                                               atomic.Int64
}

func (m *QueueMetrics) sample(queue string) *queueSample {
	if m == nil {
		return &queueSample{}
	}
	v, _ := m.queues.LoadOrStore(queue, &queueSample{})
	return v.(*queueSample)
}
func (m *QueueMetrics) WriteMetrics(w io.Writer) {
	if m == nil {
		return
	}
	m.queues.Range(func(k, v any) bool {
		q := v.(*queueSample)
		for name, value := range map[string]uint64{"index_rebuilds_total": q.rebuilds.Load(), "incremental_keys_total": q.updated.Load(), "oldest_due_seconds": uint64(q.oldest.Load()), "takeover_delay_seconds": uint64(q.takeover.Load()), "scanned_total": q.scanned.Load(), "assigned_total": q.selected.Load(), "failed_total": q.failed.Load(), "claimed_total": q.claimed.Load(), "contended_total": q.conflicts.Load(), "work_microseconds_total": q.elapsed.Load(), "last_scan_seconds": uint64(q.lastScan.Load())} {
			fmt.Fprintf(w, "infershift_queue_%s{queue=%q} %d\n", name, k, value)
		}
		return true
	})
}
func (s *Service) partition(ctx context.Context, queue, id string) (func(string) bool, error) {
	now := s.Now().Unix()
	key := "workers/" + queue
	members := []string{}
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		members = members[:0]
		current := map[string]int64{}
		if err := tx.Read(key, &current); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		renew := current[id] <= now+3
		if renew {
			current[id] = now + 5
		}
		for k, expiry := range current {
			if expiry <= now {
				delete(current, k)
				renew = true
				continue
			}
			members = append(members, k)
		}
		if renew {
			scans := map[string]int64{}
			if err := tx.Read("worker-scan/"+queue, &scans); err != nil && !errors.Is(err, store.Missing) {
				return err
			}
			for worker := range scans {
				if current[worker] <= now {
					delete(scans, worker)
				}
			}
			scans[id] = s.Queues.sample(queue).lastScan.Load()
			tx.Put("worker-scan/"+queue, scans)
			tx.Put(key, current)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(members)
	return func(k string) bool {
		winner := ""
		var best uint64
		for _, m := range members {
			sum := sha256.Sum256([]byte(m + "/" + k))
			n := binary.BigEndian.Uint64(sum[:8])
			if winner == "" || n > best {
				winner = m
				best = n
			}
		}
		return winner == id
	}, nil
}
func (m *queueSample) execute(ctx context.Context, k string, f RunJob) error {
	start := time.Now()
	m.claimed.Add(1)
	err := f(ctx, k)
	m.elapsed.Add(uint64(time.Since(start).Microseconds()))
	return err
}
