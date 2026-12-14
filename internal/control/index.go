package control

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"infershift/internal/store"
	"slices"
	"time"
)

type dueJob struct {
	key string
	due int64
}
type queueIndex struct {
	prefix  string
	shards  [256]map[string]int64
	changes chan store.Change
	stop    context.CancelFunc
	rebuilt int64
	stats   *queueSample
}

func newIndex(queue string, stats *queueSample) *queueIndex {
	return &queueIndex{prefix: queue + "/", stats: stats}
}
func (x *queueIndex) close() {
	if x.stop != nil {
		x.stop()
		x.stop = nil
	}
	x.changes = nil
}
func (x *queueIndex) load(ctx context.Context, s *Service, keys []string) error {
	rows, err := store.Many[json.RawMessage](ctx, s.DB, "", keys)
	if err != nil {
		return err
	}
	for _, k := range keys {
		slot := sha256.Sum256([]byte(k))[0]
		shard := x.shards[slot]
		if shard == nil {
			shard = map[string]int64{}
			x.shards[slot] = shard
		}
		raw, ok := rows[k]
		if !ok {
			delete(shard, k)
			continue
		}
		due := s.Now().Unix()
		if string(raw) == "true" {
			if old, exists := shard[k]; exists {
				due = old
			}
		} else if json.Unmarshal(raw, &due) != nil || due < 0 || string(raw) == "null" {
			delete(shard, k)
			x.stats.failed.Add(1)
			continue
		}
		shard[k] = due
	}
	x.stats.scanned.Add(uint64(len(keys)))
	return nil
}
func (x *queueIndex) rebuild(ctx context.Context, s *Service) error {
	x.close()
	poll, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	feed, live := s.DB.(store.Feed)
	var rev int64
	if live {
		var err error
		rev, err = feed.Head(poll, x.prefix)
		if err != nil {
			return err
		}
	}
	x.shards = [256]map[string]int64{}
	after := ""
	for {
		keys, err := s.DB.Scan(poll, x.prefix, after, 256)
		if err != nil {
			return err
		}
		if len(keys) > 0 {
			if err := x.load(poll, s, keys); err != nil {
				return err
			}
		}
		if len(keys) < 256 {
			break
		}
		after = keys[len(keys)-1]
	}
	x.rebuilt = s.Now().Unix()
	x.stats.rebuilds.Add(1)
	if live {
		updates := make(chan store.Change, 256)
		x.changes = updates
		follow, stop := context.WithCancel(ctx)
		x.stop = stop
		go func() {
			defer close(updates)
			_ = feed.Follow(follow, x.prefix, rev, func(c store.Change) error {
				select {
				case updates <- c:
					return nil
				case <-follow.Done():
					return follow.Err()
				}
			})
		}()
	}
	return nil
}
func (x *queueIndex) refresh(ctx context.Context, s *Service) error {
	if x.changes == nil || s.Now().Unix()-x.rebuilt >= 60 {
		return x.rebuild(ctx, s)
	}
	keys := map[string]bool{}
	for range 256 {
		select {
		case change, ok := <-x.changes:
			if !ok {
				return x.rebuild(ctx, s)
			}
			for _, suffix := range change.Keys {
				keys[x.prefix+suffix] = true
			}
		default:
			goto apply
		}
	}
apply:
	if len(keys) == 0 {
		return nil
	}
	all := make([]string, 0, len(keys))
	for k := range keys {
		all = append(all, k)
	}
	poll, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	if err := x.load(poll, s, all); err != nil {
		x.close()
		return err
	}
	x.stats.updated.Add(uint64(len(all)))
	return nil
}

func (x *queueIndex) ready(owns func(string) bool, now int64) []string {
	var due []dueJob
	for i, shard := range x.shards {
		if len(shard) == 0 || !owns(fmt.Sprintf("%s%02x", x.prefix, i)) {
			continue
		}
		for k, v := range shard {
			if v <= now {
				due = append(due, dueJob{k, v})
			}
		}
	}
	slices.SortFunc(due, func(a, b dueJob) int { return cmp.Or(cmp.Compare(a.due, b.due), cmp.Compare(a.key, b.key)) })
	lag := int64(0)
	if len(due) > 0 {
		lag = now - due[0].due
	}
	x.stats.oldest.Store(lag)
	out := make([]string, len(due))
	for i, v := range due {
		out[i] = v.key
		if x.prefix == "watch/" {
			x.shards[sha256.Sum256([]byte(v.key))[0]][v.key] = now + 1
		}
	}
	return out
}
