package store

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	client "go.etcd.io/etcd/client/v3"
)

const (
	pendingPrefix    = "@blob-gc/pending/"
	pinPrefix        = "@blob-gc/pin/"
	importKey        = "@blob-gc/import"
	blobLeaseSeconds = 120
	gcPage           = 64
)

type importPage struct {
	rev  int64
	next string
}

// Put a durable ticket and a temporary lease in the same transaction,
// before the first chunk. Each attempt has its own pin, even when content
// is shared. The ticket revision prevents an ABA race after lease expiry.
func (e Etcd) pinBlobs(ctx context.Context, digests []string, legacy *importPage) (string, int64, error) {
	var ops []client.Op
	var checks []client.Cmp
	var pin string
	if len(digests) > 0 {
		lease, err := e.Client.Grant(ctx, blobLeaseSeconds)
		if err != nil {
			return "", 0, err
		}
		pin = pinPrefix + strconv.FormatInt(int64(lease.ID), 16)
		ops = append(ops, client.OpPut(e.Prefix+pin, strings.Join(digests, ","), client.WithLease(lease.ID)))
		for _, d := range digests {
			ops = append(ops, client.OpPut(e.Prefix+pendingPrefix+d, "1"))
		}
	}
	if legacy != nil {
		key := e.Prefix + importKey
		checks = append(checks, client.Compare(client.ModRevision(key), "=", legacy.rev))
		ops = append(ops, client.OpPut(key, legacy.next))
	}
	result, err := e.Client.Txn(ctx).If(checks...).Then(ops...).Commit()
	if err != nil {
		return "", 0, err
	}
	if !result.Succeeded {
		return "", 0, Conflict
	}
	return pin, result.Header.Revision, nil
}

func validBlobID(d string) bool {
	if len(d) != 64 || d != strings.ToLower(d) {
		return false
	}
	_, err := hex.DecodeString(d)
	return err == nil
}

// Old RC7 stores had no tickets. Walk keys only, persisting a bounded
// checkpoint so a restart never skips a partially inspected namespace.
// All new staging operations register their own tickets unconditionally.
func (e Etcd) adoptBlobs(ctx context.Context) error {
	key := e.Prefix + importKey
	progress, err := e.Client.Get(ctx, key)
	if err != nil {
		return err
	}
	page := importPage{next: "done"}
	prefix := e.Prefix + "@blob/"
	start := prefix
	if len(progress.Kvs) != 0 {
		row := progress.Kvs[0]
		after := string(row.Value)
		if after == "done" {
			return nil
		}
		if !validBlobID(after) {
			return damaged
		}
		start = client.GetPrefixRangeEnd(prefix + after + "/")
		page.rev = row.ModRevision
	}
	r, err := e.Client.Get(ctx, start, client.WithRange(client.GetPrefixRangeEnd(prefix)), client.WithLimit(gcPage), client.WithKeysOnly())
	if err != nil {
		return err
	}
	digests := map[string]bool{}
	for _, kv := range r.Kvs {
		d, _, ok := strings.Cut(strings.TrimPrefix(string(kv.Key), prefix), "/")
		if !ok || !validBlobID(d) {
			return damaged
		}
		digests[d] = true
		if r.More {
			page.next = d
		}
	}
	_, _, err = e.pinBlobs(ctx, slices.Sorted(maps.Keys(digests)), &page)
	if errors.Is(err, Conflict) {
		return nil // Another replica imported this page.
	}
	return err
}

type BlobSweep struct {
	Next                                                       string
	Candidates, Pinned, Referenced, Conflicts, Removed, Chunks int64
}

// SweepBlobs visits at most one page of durable tickets. Readers of an
// earlier revision continue to resolve their pinned chunks via MVCC.
// An incomplete scan (timeout, compaction, malformed pin) cannot authorize
// a deletion. All replicas can race safely on the same ticket.
func (e Etcd) SweepBlobs(ctx context.Context, after string) (BlobSweep, error) {
	var out BlobSweep
	if e.Prefix == "" || !strings.HasSuffix(e.Prefix, "/") || after != "" && !validBlobID(after) {
		return out, errors.New("invalid blob sweep scope")
	}
	if err := e.adoptBlobs(ctx); err != nil {
		return out, err
	}
	prefix := e.Prefix + pendingPrefix
	start := prefix
	if after != "" {
		start += after + "\x00"
	}
	r, err := e.Client.Get(ctx, start, client.WithRange(client.GetPrefixRangeEnd(prefix)), client.WithLimit(gcPage))
	if err != nil {
		return out, err
	}
	if len(r.Kvs) == 0 {
		return out, nil
	}
	snapshot := r.Header.Revision
	pending := map[string]int64{}
	for _, row := range r.Kvs {
		d := strings.TrimPrefix(string(row.Key), prefix)
		if !validBlobID(d) || string(row.Value) != "1" {
			return out, damaged
		}
		pending[d] = row.ModRevision
		if r.More {
			out.Next = d
		}
	}
	out.Candidates = int64(len(pending))
	pins := e.Prefix + pinPrefix
	if err = e.visit(ctx, pins, client.GetPrefixRangeEnd(pins), snapshot, func(data []byte) error {
		for _, d := range strings.Split(string(data), ",") {
			if !validBlobID(d) {
				return damaged
			}
			if _, ok := pending[d]; ok {
				delete(pending, d)
				out.Pinned++
			}
		}
		return nil
	}); err != nil || len(pending) == 0 {
		return out, err
	}

	// References are stored as top-level physical values, including pages.
	// Skip chunk bodies entirely, regardless of how many bytes were staged.
	live := map[string]bool{}
	mark := func(v []byte) error {
		if !bytes.HasPrefix(v, []byte(pointer)) {
			return nil
		}
		d := string(v[len(pointer):])
		if !validBlobID(d) {
			return damaged
		}
		if _, ok := pending[d]; ok {
			live[d] = true
		}
		return nil
	}
	blobs := e.Prefix + "@blob/"
	if err = e.visit(ctx, e.Prefix, blobs, snapshot, mark); err != nil {
		return out, err
	}
	if err = e.visit(ctx, client.GetPrefixRangeEnd(blobs), client.GetPrefixRangeEnd(e.Prefix), snapshot, mark); err != nil {
		return out, err
	}
	for _, d := range slices.Sorted(maps.Keys(pending)) {
		ticket := prefix + d
		checks := []client.Cmp{client.Compare(client.ModRevision(ticket), "=", pending[d])}
		ops := []client.Op{client.OpDelete(ticket)}
		if !live[d] {
			path := blobs + d + "/"
			if err := e.checkChunkKeys(ctx, path, snapshot); err != nil {
				return out, err
			}
			checks = append(checks, client.Compare(client.ModRevision(path), "<", snapshot+1).WithPrefix())
			ops = append(ops, client.OpDelete(path, client.WithPrefix()))
		}
		res, err := e.Client.Txn(ctx).If(checks...).Then(ops...).Commit()
		if err != nil {
			return out, err
		}
		if !res.Succeeded {
			out.Conflicts++
			continue
		}
		if live[d] {
			out.Referenced++
			continue
		}
		out.Removed++
		out.Chunks += res.Responses[1].GetResponseDeleteRange().Deleted
	}
	return out, nil
}

// Partial uploads can have gaps. Never range-delete an unknown key layout.
func (e Etcd) checkChunkKeys(ctx context.Context, path string, rev int64) error {
	const limit = (maxValue + chunkSize - 1) / chunkSize
	r, err := e.Client.Get(ctx, path, client.WithPrefix(), client.WithKeysOnly(), client.WithRev(rev), client.WithLimit(limit))
	if err != nil {
		return err
	}
	if r.More {
		return damaged
	}
	for _, kv := range r.Kvs {
		name := strings.TrimPrefix(string(kv.Key), path)
		i, err := strconv.Atoi(name)
		if err != nil || i < 0 || i >= limit || name != fmt.Sprintf("%04d", i) {
			return damaged
		}
	}
	return nil
}

func (e Etcd) visit(ctx context.Context, start, end string, rev int64, fn func([]byte) error) error {
	// Range also counts keys beyond its returned page. Bound that work
	// with sparse key-only boundaries, then fetch at most 64 values at
	// once. The linearizable ticket read already fixed the revision.
	for start < end {
		bounds, err := e.Client.Get(ctx, start, client.WithRange(end), client.WithRev(rev), client.WithSerializable(), client.WithKeysOnly(), client.WithLimit(2048))
		if err != nil {
			return err
		}
		if !bounds.More && bounds.Count != int64(len(bounds.Kvs)) {
			return damaged
		}
		if len(bounds.Kvs) == 0 {
			if bounds.More {
				return damaged
			}
			return nil
		}
		next := string(bounds.Kvs[len(bounds.Kvs)-1].Key) + "\x00"
		if err := e.visitValues(ctx, start, next, rev, bounds, fn); err != nil {
			return err
		}
		if !bounds.More {
			return nil
		}
		start = next
	}
	return nil
}

func (e Etcd) visitValues(ctx context.Context, start, end string, rev int64, bounds *client.GetResponse, fn func([]byte) error) error {
	seen := 0
	for {
		page, err := e.Client.Get(ctx, start, client.WithRange(end), client.WithRev(rev), client.WithSerializable(), client.WithLimit(gcPage))
		if err != nil {
			return err
		}
		for _, row := range page.Kvs {
			if seen >= len(bounds.Kvs) || !bytes.Equal(bounds.Kvs[seen].Key, row.Key) || bounds.Kvs[seen].ModRevision != row.ModRevision {
				return damaged
			}
			seen++
			if err := fn(row.Value); err != nil {
				return err
			}
			start = string(row.Key) + "\x00"
		}
		if !page.More {
			if seen != len(bounds.Kvs) {
				return damaged
			}
			return nil
		}
		if len(page.Kvs) == 0 {
			return fmt.Errorf("empty blob sweep page at revision %d", rev)
		}
	}
}
