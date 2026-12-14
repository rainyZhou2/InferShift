package recovery

import (
	"bytes"
	"crypto/sha256"
	"infershift/internal/activity"
	"infershift/internal/control"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRejectCorruptSnapshotAndDoNotOverwrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "backup.db")
	body := make([]byte, 4096)
	hash := sha256.Sum256(body)
	if _, err := Snapshot(bytes.NewReader(body), path); err == nil {
		t.Fatal("no digest")
	}
	raw := append(body, hash[:]...)
	raw[0] = 1
	if _, err := Snapshot(bytes.NewReader(raw), path); err == nil {
		t.Fatal("wrong checksum")
	}
	raw[0] = 0
	if _, err := Snapshot(bytes.NewReader(raw), path); err != nil {
		t.Fatal(err)
	}
	if _, err := Snapshot(bytes.NewReader(raw), path); err == nil {
		t.Fatal("overwritten")
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0600 {
		t.Fatal(info, err)
	}
}
func TestArchiveScopeAndPreserveUnconfirmed(t *testing.T) {
	s := &control.Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(200000, 0) }}
	ctx := t.Context()
	if err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		tx.Put("activity/test/scope/a", activity.Record{At: 1, Status: 201})
		tx.Put("activity/test/scope/b", activity.Record{At: 2})
		tx.Put("activity/test/other/a", activity.Record{At: 1, Status: 200})
		tx.Put("activity/test/scope/c", activity.Record{At: 199999, Status: 403})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	o := Options{Tenant: "test", Scope: "scope", Directory: dir, Days: 1}
	if n, err := Archive(ctx, s, o); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	o.Prune = true
	if n, err := Archive(ctx, s, o); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if keys, err := s.DB.Scan(ctx, "activity/", "", 8); err != nil || len(keys) != 3 {
		t.Fatal(keys, err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
		t.Fatal(files, err)
	}
}
