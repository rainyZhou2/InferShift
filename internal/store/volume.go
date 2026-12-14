package store

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"

	client "go.etcd.io/etcd/client/v3"
)

const (
	maxValue     = 64 << 20
	chunkSize    = 448 << 10
	inlineBudget = 1024 << 10
	zipped       = "\x00z1"
	pointer      = "\x00b1"
)

var damaged = errors.New("invalid or incomplete stored value")

// Keep old JSON rows readable. Only the final transaction can make the
// content-addressed chunks reachable through an application key.
func encodeValue(data []byte) ([]byte, error) {
	if len(data) > maxValue {
		return nil, damaged
	}
	if len(data) < 4096 {
		return data, nil
	}
	var buf bytes.Buffer
	buf.WriteString(zipped)
	w, err := zlib.NewWriterLevel(&buf, zlib.BestSpeed)
	if err != nil {
		return nil, err
	}
	if _, err = w.Write(data); err != nil {
		return nil, err
	}
	if err = w.Close(); err != nil {
		return nil, err
	}
	if buf.Len() >= len(data) {
		return data, nil
	}
	return buf.Bytes(), nil
}

func (e Etcd) stage(ctx context.Context, writes map[string][]byte, reads map[string]int64) error {
	size := 0
	for k, v := range writes {
		// Logical writes must never install a pointer outside the lease fence.
		if strings.HasPrefix(k, "@blob/") || strings.HasPrefix(k, "@blob-gc/") || bytes.HasPrefix(v, []byte(pointer)) {
			return damaged
		}
		raw, err := encodeValue(v)
		if err != nil {
			return err
		}
		writes[k] = raw
		size += len(k) + len(raw)
	}
	if size <= inlineBudget {
		return nil
	}
	keys := slices.Collect(maps.Keys(writes))
	slices.SortFunc(keys, func(a, b string) int { return len(writes[b]) - len(writes[a]) })
	blobs := map[string][]byte{}
	for _, key := range keys {
		data := writes[key]
		if size <= inlineBudget {
			break
		}
		if len(data) < 4096 {
			return errors.New("transaction metadata too large")
		}
		digest := fmt.Sprintf("%x", sha256.Sum256(data))
		blobs[digest] = data
		writes[key] = []byte(pointer + digest)
		size -= len(data) - len(writes[key])
	}
	// One lease covers this whole upload, including same-digest retries.
	// Expired writers cannot append chunks or publish an outdated pointer.
	pin, revision, err := e.pinBlobs(ctx, slices.Sorted(maps.Keys(blobs)), nil)
	if err != nil {
		return err
	}
	reads[pin] = revision
	if len(writes)+len(blobs)+1 <= 128 {
		// This publication makes these digests reachable. If metadata does
		// not fit, leave the tickets for the fixed-revision collector instead.
		writes[pin] = nil
		for digest := range blobs {
			writes[pendingPrefix+digest] = nil
		}
	}
	for digest, data := range blobs {
		for i := 0; i*chunkSize < len(data); i++ {
			block := data[i*chunkSize : min((i+1)*chunkSize, len(data))]
			name := fmt.Sprintf("%s@blob/%s/%04d", e.Prefix, digest, i)
			resp, err := e.Client.Txn(ctx).If(client.Compare(client.ModRevision(e.Prefix+pin), "=", revision), client.Compare(client.CreateRevision(name), "=", 0)).Then(client.OpPut(name, string(block))).Else(client.OpGet(name), client.OpGet(e.Prefix+pin, client.WithKeysOnly())).Commit()
			if err != nil {
				return err
			}
			if !resp.Succeeded {
				active := resp.Responses[1].GetResponseRange().Kvs
				if len(active) != 1 || active[0].ModRevision != revision {
					return Conflict
				}
				prior := resp.Responses[0].GetResponseRange().Kvs
				if len(prior) != 1 || !bytes.Equal(prior[0].Value, block) {
					return damaged
				}
			}
		}
	}
	return nil
}

func (e Etcd) hydrate(ctx context.Context, data []byte, rev int64) ([]byte, error) {
	if bytes.HasPrefix(data, []byte(pointer)) {
		digest := string(data[len(pointer):])
		if _, err := hex.DecodeString(digest); err != nil || len(digest) != 64 {
			return nil, damaged
		}
		prefix := e.Prefix + "@blob/" + digest + "/"
		data = nil
		for start := prefix; ; {
			r, err := e.Client.Get(ctx, start, client.WithRange(client.GetPrefixRangeEnd(prefix)), client.WithRev(rev), client.WithLimit(6))
			if err != nil {
				return nil, err
			}
			if len(r.Kvs) == 0 {
				return nil, damaged
			}
			for _, row := range r.Kvs {
				if len(data)+len(row.Value) > maxValue || len(row.Value) == 0 || len(row.Value) > chunkSize {
					return nil, damaged
				}
				data = append(data, row.Value...)
				start = string(row.Key) + "\x00"
			}
			if !r.More {
				break
			}
		}
		if !strings.EqualFold(fmt.Sprintf("%x", sha256.Sum256(data)), digest) {
			return nil, damaged
		}
	}
	if !bytes.HasPrefix(data, []byte(zipped)) {
		return data, nil
	}
	r, err := zlib.NewReader(bytes.NewReader(data[len(zipped):]))
	if err != nil {
		return nil, damaged
	}
	defer r.Close()
	out, err := io.ReadAll(io.LimitReader(r, maxValue+1))
	if err != nil || len(out) > maxValue {
		return nil, damaged
	}
	return out, nil
}
