package store

import (
	"context"
	"errors"
	"maps"
	"strings"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	client "go.etcd.io/etcd/client/v3"
)

type Etcd struct {
	Client *client.Client
	Prefix string
}

func (e Etcd) Get(ctx context.Context, k string) (Entry, error) {
	rows, err := e.Batch(ctx, []string{k})
	return rows[k], err
}
func (e Etcd) revision(ctx context.Context, k string) (int64, error) {
	r, err := e.Client.Get(ctx, e.Prefix+k, client.WithKeysOnly())
	if err != nil || len(r.Kvs) == 0 {
		return 0, err
	}
	return r.Kvs[0].ModRevision, nil
}

func (e Etcd) Scan(ctx context.Context, prefix, after string, limit int) ([]string, error) {
	if strings.HasPrefix(prefix, "managed/") || strings.HasPrefix(prefix, "ledger/") || strings.HasPrefix(prefix, "fences/") {
		return e.pageScan(ctx, prefix, after, limit)
	}
	start := e.Prefix + prefix
	if after != "" {
		start = e.Prefix + after + "\x00"
	}
	r, err := e.Client.Get(ctx, start, client.WithRange(client.GetPrefixRangeEnd(e.Prefix+prefix)), client.WithKeysOnly(), client.WithLimit(int64(limit)))
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(r.Kvs))
	for _, kv := range r.Kvs {
		keys = append(keys, strings.TrimPrefix(string(kv.Key), e.Prefix))
	}
	return keys, nil
}

func (e Etcd) Commit(ctx context.Context, reads map[string]int64, writes map[string][]byte) (bool, error) {
	return e.commit(ctx, reads, writes, nil)
}
func (e Etcd) commit(ctx context.Context, reads map[string]int64, writes map[string][]byte, refresh map[string]bool) (bool, error) {
	checksIn := make(map[string]int64, len(reads))
	maps.Copy(checksIn, reads)
	changes := make(map[string][]byte, len(writes))
	maps.Copy(changes, writes)
	for k := range writes {
		if g := generation(k); g != "" {
			changes[g] = []byte("true")
			if !refresh[k] || reads[k] == 0 || writes[k] == nil {
				changes["@eligible/"+g] = []byte("true")
			}
		}
	}
	reads, writes = checksIn, changes
	if err := e.fold(ctx, reads, writes); err != nil {
		if errors.Is(err, Conflict) {
			return false, nil
		}
		return false, err
	}
	if max(len(reads), len(writes)) > 120 {
		return false, errors.New("transaction too large")
	}
	if err := e.stage(ctx, writes, reads); err != nil {
		if errors.Is(err, Conflict) {
			return false, nil
		}
		return false, err
	}
	checks := make([]client.Cmp, 0, len(reads))
	for k, v := range reads {
		checks = append(checks, client.Compare(client.ModRevision(e.Prefix+k), "=", v))
	}
	ops := make([]client.Op, 0, len(writes))
	for k, v := range writes {
		if v == nil {
			ops = append(ops, client.OpDelete(e.Prefix+k))
		} else {
			ops = append(ops, client.OpPut(e.Prefix+k, string(v)))
		}
	}
	r, err := e.Client.Txn(ctx).If(checks...).Then(ops...).Commit()
	return err == nil && r.Succeeded, err
}

func (e Etcd) Batch(ctx context.Context, keys []string) (map[string]Entry, error) {
	set, err := e.load(ctx, keys)
	if err != nil {
		return nil, err
	}
	out := make(map[string]Entry, len(keys))
	for _, k := range keys {
		if row := set.get(k); row.Revision != 0 {
			out[k] = row
		}
	}
	return out, nil
}

// Read-only range transactions can straddle a leader election. Retry
// only those reads, preserving their pinned revision and caller deadline.
// Never replay an ambiguous write transaction here.
func (e Etcd) readRanges(ctx context.Context, ops []client.Op) (*client.TxnResponse, error) {
	for attempt := 0; ; attempt++ {
		result, err := e.Client.Txn(ctx).Then(ops...).Commit()
		if attempt >= 18 || !errors.Is(err, rpctypes.ErrLeaderChanged) && !errors.Is(err, rpctypes.ErrNoLeader) {
			return result, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
}

const readPageSize = 96

// The first transaction pins a single cluster revision. The other lanes
// perform read-only transactions at exactly that revision, including blob
// hydration. Never return partial results (including after compaction).
func (e Etcd) rawBatch(ctx context.Context, keys []string, revision int64) (map[string]Entry, int64, error) {
	if len(keys) <= 2*readPageSize {
		return e.readPages(ctx, keys, revision)
	}
	data, rev, err := e.readPages(ctx, keys[:readPageSize], revision)
	if err != nil {
		return nil, 0, err
	}
	if rev <= 0 {
		return nil, 0, Conflict
	}
	keys = keys[readPageSize:]
	const width = 4
	pages := (len(keys) + readPageSize - 1) / readPageSize
	lanes := min(width, pages)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var results [width]map[string]Entry
	var wg sync.WaitGroup
	var failed sync.Once
	for i := range lanes {
		start := i * pages / lanes * readPageSize
		end := min(len(keys), (i+1)*pages/lanes*readPageSize)
		wg.Go(func() {
			rows, _, readErr := e.readPages(ctx, keys[start:end], rev)
			if readErr != nil {
				failed.Do(func() { err = readErr; cancel() })
				return
			}
			results[i] = rows
		})
	}
	wg.Wait()
	if err != nil {
		return nil, 0, err
	}
	for _, rows := range results[:lanes] {
		maps.Copy(data, rows)
	}
	return data, rev, nil
}

func (e Etcd) readPages(ctx context.Context, keys []string, revision int64) (map[string]Entry, int64, error) {
	data := make(map[string]Entry, len(keys))
	for len(keys) > 0 {
		n := min(len(keys), readPageSize)
		ops := make([]client.Op, n)
		for i, k := range keys[:n] {
			ops[i] = client.OpGet(e.Prefix+k, client.WithRev(revision))
		}
		r, err := e.readRanges(ctx, ops)
		if err != nil {
			return nil, 0, err
		}
		if revision == 0 {
			revision = r.Header.Revision
		}
		for i, item := range r.Responses {
			if values := item.GetResponseRange().Kvs; len(values) > 0 {
				v, err := e.hydrate(ctx, values[0].Value, revision)
				if err != nil {
					return nil, 0, err
				}
				data[keys[i]] = Entry{Value: v, Revision: values[0].ModRevision}
			}
		}
		keys = keys[n:]
	}
	return data, revision, nil
}
