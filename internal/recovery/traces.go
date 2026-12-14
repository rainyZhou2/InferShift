package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/routing"
	"infershift/internal/store"
)

type traceArchive struct {
	Key         string
	Trace       routing.Trace
	RequestHash string
	Resolution  *routing.Resolution `json:",omitempty"`
}

func readArchiveSource(tx *store.Tx, key string, dst any) error {
	var raw json.RawMessage
	if err := tx.Read(key, &raw); err != nil {
		return err
	}
	if err := model.Decode(raw, dst); err != nil {
		return store.Missing
	}
	return nil
}

func readTerminal(tx *store.Tx, key, domain string, cutoff int64) (traceArchive, error) {
	var t routing.Trace
	var empty traceArchive
	if err := readArchiveSource(tx, key, &t); errors.Is(err, store.Missing) {
		return empty, nil
	} else if err != nil {
		return empty, err
	}
	if !model.ID.MatchString(t.RequestID) || !model.Digest.MatchString(t.Plan) || t.At <= 0 || t.At >= cutoff || t.ElapsedMS < 0 || t.ElapsedMS/1000 >= cutoff-t.At ||
		key != fmt.Sprintf("trace/%s%016d/%s", domain, model.MaxInt-t.At, t.RequestID) {
		return empty, nil
	}
	row := traceArchive{Key: key, Trace: t}
	switch t.State {
	case "FINISHED":
		if t.Reason != "" {
			return empty, nil
		}
	case "REJECTED":
		if t.Reason != "grant-exhausted" && t.Reason != "no-ready-route" {
			return empty, nil
		}
	case "RECONCILED":
		var v routing.Resolution
		if err := readArchiveSource(tx, "resolution/"+domain+t.RequestID, &v); errors.Is(err, store.Missing) {
			return empty, nil
		} else if err != nil {
			return empty, err
		}
		adjusted := v.Original
		adjusted.State, adjusted.Reason = "RECONCILED", v.Review.Outcome
		if v.Original.State != "STARTING" && v.Original.State != "HOLD" || v.Review.Outcome != "TERMINATED" && v.Review.Outcome != "NOT_EXECUTED" || v.Proof.Watermark <= t.At || !model.ID.MatchString(v.Proof.GrantID) ||
			v.At < t.At || v.At >= cutoff || v.Reviewer == "" || adjusted != t || v.Review.RequestID != t.RequestID ||
			v.Review.TraceDigest != model.Hash(v.Original) || !v.Review.MatchesRelease(v.Proof) || v.Proof.RequestID != t.RequestID || v.Proof.Plan != t.Plan ||
			!model.Digest.MatchString(v.Proof.Drain) || !model.Digest.MatchString(v.Review.KV) || !model.Digest.MatchString(v.Review.Engine) {
			return empty, nil
		}
		row.Resolution = &v
	default:
		return empty, nil
	}
	var request struct {
		Hash  string
		Trace routing.Trace
	}
	if err := readArchiveSource(tx, "request/"+domain+t.RequestID, &request); errors.Is(err, store.Missing) {
		return empty, nil
	} else if err != nil {
		return empty, err
	}
	if request.Trace != t || !model.Digest.MatchString(request.Hash) {
		return empty, nil
	}
	row.RequestHash = request.Hash
	return row, nil
}

func archiveTerminal(ctx context.Context, db store.Backend, o Options, domain string, cutoff int64, rows []traceArchive) error {
	var body bytes.Buffer
	for _, row := range rows {
		body.Write(model.Canonical(row))
		body.WriteByte('\n')
	}
	name := fmt.Sprintf("trace.%s.%s.%x.jsonl", o.Tenant, o.Scope, sha256.Sum256(body.Bytes()))
	path := filepath.Join(o.Directory, name)
	if !o.Prune {
		err := persist(o.Directory, bytes.NewReader(body.Bytes()), func(f *os.File) (string, error) {
			if err := f.Chmod(0400); err != nil {
				return "", err
			}
			return path, f.Sync()
		})
		if err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	}
	stat, err := os.Lstat(path)
	if err != nil || !stat.Mode().IsRegular() || stat.Mode().Perm() != 0400 || stat.Size() != int64(body.Len()) {
		return errors.New("expected a sealed trace archive")
	}
	raw, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(raw, body.Bytes()) {
		return errors.New("trace archive mismatch")
	}
	if !o.Prune {
		return nil
	}
	return store.Update(ctx, db, func(tx *store.Tx) error {
		for _, row := range rows {
			current, err := readTerminal(tx, row.Key, domain, cutoff)
			if err != nil {
				return err
			}
			if model.Hash(current) != model.Hash(row) {
				return store.Conflict
			}
			tx.Delete(row.Key)
		}
		return nil
	})
}

func ArchiveTraces(ctx context.Context, s *control.Service, o Options) (int, error) {
	if o.Directory == "" || !model.ID.MatchString(o.Tenant) || !model.ID.MatchString(o.Scope) || o.Days < 1 || o.Days > 3650 {
		return 0, errors.New("invalid archive options")
	}
	domain := o.Tenant + "/" + o.Scope + "/"
	cutoff := s.Now().Unix() - int64(o.Days)*86400
	prefix := "trace/" + domain
	after := fmt.Sprintf("%s%016d/~", prefix, model.MaxInt-cutoff)
	count := 0
	for {
		keys, err := s.DB.Scan(ctx, prefix, after, 32)
		if err != nil {
			return count, err
		}
		var rows []traceArchive
		err = store.Update(ctx, s.DB, func(tx *store.Tx) error {
			rows = rows[:0]
			for _, key := range keys {
				row, err := readTerminal(tx, key, domain, cutoff)
				if err != nil {
					return err
				}
				if row.Key != "" {
					rows = append(rows, row)
				}
			}
			return nil
		})
		if err != nil {
			return count, err
		}
		if len(rows) > 0 {
			if err := archiveTerminal(ctx, s.DB, o, domain, cutoff, rows); err != nil {
				return count, err
			}
			count += len(rows)
		}
		if len(keys) < 32 {
			return count, nil
		}
		after = keys[len(keys)-1]
	}
}
