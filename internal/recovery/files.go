package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"infershift/internal/activity"
	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/store"
	"io"
	"os"
	"path/filepath"
)

func persist(dir string, source io.Reader, target func(*os.File) (string, error)) error {
	f, err := os.CreateTemp(dir, ".staging-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if _, err = io.Copy(f, source); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	path, err := target(f)
	if err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Link(f.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func Snapshot(r io.Reader, path string) (string, error) {
	var digest string
	err := persist(filepath.Dir(path), r, func(f *os.File) (string, error) {
		end, err := f.Seek(0, io.SeekEnd)
		if err != nil {
			return "", err
		}
		n := end - sha256.Size
		if n <= 0 || n%512 != 0 {
			return "", errors.New("invalid snapshot size")
		}
		expected := make([]byte, sha256.Size)
		if _, err = f.ReadAt(expected, n); err != nil {
			return "", err
		}
		h := sha256.New()
		if _, err = io.CopyN(h, io.NewSectionReader(f, 0, n), n); err != nil {
			return "", err
		}
		if !bytes.Equal(h.Sum(nil), expected) {
			return "", errors.New("corrupt snapshot")
		}
		digest = fmt.Sprintf("sha256:%x", expected)
		return path, nil
	})
	return digest, err
}

type Options struct {
	Tenant, Scope, Directory string
	Days                     int
	Prune                    bool
}
type item struct {
	Key   string
	Trace activity.Record
}

func archiveBatch(ctx context.Context, s *control.Service, o Options, items []item) error {
	var data bytes.Buffer
	for _, row := range items {
		data.Write(model.Canonical(row))
		data.WriteByte('\n')
	}
	path := filepath.Join(o.Directory, fmt.Sprintf("%s.%s.%x.jsonl", o.Tenant, o.Scope, sha256.Sum256(data.Bytes())))
	err := persist(o.Directory, bytes.NewReader(data.Bytes()), func(*os.File) (string, error) { return path, nil })
	if err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() != int64(data.Len()) {
		return errors.New("archive file mismatch")
	}
	raw, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(raw, data.Bytes()) {
		return errors.New("archive verification failed")
	}
	if !o.Prune {
		return nil
	}
	return store.Update(ctx, s.DB, func(tx *store.Tx) error {
		for _, row := range items {
			var v activity.Record
			if err := tx.Read(row.Key, &v); errors.Is(err, store.Missing) {
				continue
			} else if err != nil {
				return err
			}
			if v != row.Trace {
				return store.Conflict
			}
			tx.Delete(row.Key)
		}
		return nil
	})
}
func Archive(ctx context.Context, s *control.Service, o Options) (int, error) {
	if o.Directory == "" || !model.ID.MatchString(o.Tenant) || !model.ID.MatchString(o.Scope) || o.Days < 1 || o.Days > 3650 {
		return 0, errors.New("invalid archive options")
	}
	cutoff := s.Now().Unix() - int64(o.Days)*86400
	prefix := "activity/" + o.Tenant + "/" + o.Scope + "/"
	count := 0
	after := ""
	for {
		keys, err := s.DB.Scan(ctx, prefix, after, 96)
		if err != nil {
			return count, err
		}
		records, err := store.Many[activity.Record](ctx, s.DB, "", keys)
		if err != nil {
			return count, err
		}
		var items []item
		for _, k := range keys {
			r, ok := records[k]
			after = k
			if ok && r.At < cutoff && r.Status > 0 {
				items = append(items, item{k, r})
			}
		}
		if len(items) > 0 {
			if err = archiveBatch(ctx, s, o, items); err != nil {
				return count, err
			}
			count += len(items)
		}
		if len(keys) < 96 {
			return count, nil
		}
	}
}
