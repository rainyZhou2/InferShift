package control

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"infershift/internal/model"
	"infershift/internal/store"
)

type RunJob func(context.Context, string) error

type claim struct {
	ID    string
	Until int64
	// Old workers understand whole seconds. Round that deadline up so
	// they cannot steal a sub-second tail during a rolling upgrade.
	UntilMS int64 `json:",omitempty"`
}

func (s *Service) work(ctx context.Context, item string, run RunJob) error {
	queue, _, _ := strings.Cut(item, "/")
	ttl, timeout := int64(40), 36*time.Second
	if queue == "stop" || queue == "watch" {
		ttl, timeout = 4, 3500*time.Millisecond
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	key := "claims/" + item
	var owner claim
	var previous int64
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		owner = claim{}
		previous = 0
		var current claim
		if err := tx.Read(key, &current); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		deadline := time.Unix(current.Until, 0)
		if current.UntilMS > 0 {
			deadline = time.UnixMilli(current.UntilMS)
		}
		if s.Now().Before(deadline) {
			return nil
		}
		previous = current.Until
		var ready json.RawMessage
		if err := tx.Read(item, &ready); err != nil {
			if errors.Is(err, store.Missing) {
				return nil
			}
			return err
		}
		if string(ready) != "true" {
			var due int64
			if err := json.Unmarshal(ready, &due); err != nil {
				return err
			}
			if due > s.Now().Unix() {
				return nil
			}
		}
		now := s.Now()
		owner = claim{ID: model.NewID(), Until: now.Unix() + ttl}
		if queue == "watch" || queue == "stop" {
			owner.UntilMS = now.Add(time.Duration(ttl) * time.Second).Add(time.Millisecond - time.Nanosecond).UnixMilli()
			owner.Until = (owner.UntilMS + 999) / 1000
		}
		tx.Put(key, owner)
		return nil
	})
	if err == nil && owner.ID == "" {
		q, _, _ := strings.Cut(item, "/")
		s.Queues.sample(q).conflicts.Add(1)
	}
	if err != nil || owner.ID == "" {
		return err
	}
	if previous > 0 {
		s.Queues.sample(queue).takeover.Store(max(0, s.Now().Unix()-previous))
	}
	_, id, _ := strings.Cut(item, "/")
	jobErr := run(ctx, id)
	err = store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var lock claim
		if err := tx.Read(key, &lock); errors.Is(err, store.Missing) {
			return nil // A successor has already released its claim.
		} else if err != nil {
			return err
		}
		if lock.ID == owner.ID {
			tx.Delete(key)
		}
		return nil
	})
	return errors.Join(jobErr, err)
}

func (s *Service) Run(ctx context.Context, queue string, parallel int, run RunJob) {
	id := model.NewID()
	stats := s.Queues.sample(queue)
	index := newIndex(queue, stats)
	defer index.close()
	measure := func(ctx context.Context, k string) error { return stats.execute(ctx, k, run) }
	var wg sync.WaitGroup
	items := make(chan string, parallel)
	for range parallel {
		wg.Go(func() {
			for key := range items {
				if err := s.work(ctx, key, measure); err != nil && ctx.Err() == nil {
					stats.failed.Add(1)
					slog.Warn("job deferred", "queue", queue, "error", err)
				}
			}
		})
	}
	defer func() { close(items); wg.Wait() }()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		registration, stop := context.WithTimeout(ctx, time.Second)
		owns, regErr := s.partition(registration, queue, id)
		stop()
		if regErr != nil {
			owns = func(string) bool { return true }
		}
		if err := index.refresh(ctx, s); err != nil {
			stats.failed.Add(1)
			slog.Warn("scan deferred", "queue", queue, "error", err)
		} else {
			for _, k := range index.ready(owns, s.Now().Unix()) {
				stats.selected.Add(1)
				select {
				case <-ctx.Done():
					return
				case items <- k:
				}
			}
			stats.lastScan.Store(s.Now().Unix())
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
