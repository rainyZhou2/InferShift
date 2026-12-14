package recovery

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/routing"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestTraceArchivePreservesRequestsAndUnconfirmed(t *testing.T) {
	ctx := t.Context()
	s := &control.Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(200000, 0) }}
	prefix := "team/app/"
	if err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		for i, state := range []string{"FINISHED", "REJECTED", "HOLD", "STARTING", "UNKNOWN", "RECONCILED", "FINISHED"} {
			id := fmt.Sprint(i)
			row := routing.Trace{At: 10, RequestID: id, State: state, Plan: model.Hash("plan")}
			if state == "REJECTED" {
				row.Reason = "grant-exhausted"
			}
			if i == 6 {
				row.At = 199999
			}
			tx.Put(fmt.Sprintf("trace/%s%016d/%s", prefix, model.MaxInt-row.At, id), row)
			tx.Put("request/"+prefix+id, struct {
				Hash  string
				Trace routing.Trace
			}{model.Hash(id), row})
		}
		tx.Put("resolution/"+prefix+"5", routing.Resolution{})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	options := Options{Directory: dir, Tenant: "team", Scope: "app", Days: 1}
	run := func(want int) {
		t.Helper()
		n, err := ArchiveTraces(ctx, s, options)
		if err != nil || n != want {
			t.Fatal(n, err)
		}
	}
	run(2)
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 1 {
		t.Fatal(files, err)
	}
	path := filepath.Join(dir, files[0].Name())
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	options.Prune = true
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("bad"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0400); err != nil {
		t.Fatal(err)
	}
	if _, err := ArchiveTraces(ctx, s, options); err == nil {
		t.Fatal("pruned a mismatched archive")
	}
	if keys, err := s.DB.Scan(ctx, "trace/", "", 10); err != nil || len(keys) != 7 {
		t.Fatal(keys, err)
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0400); err != nil {
		t.Fatal(err)
	}
	run(2)
	run(0)
	for key, want := range map[string]int{"request/": 7, "trace/": 5, "resolution/": 1} {
		if keys, err := s.DB.Scan(ctx, key, "", 10); err != nil || len(keys) != want {
			t.Fatal(key, keys, err)
		}
	}
}

func TestArchiveRejectsMismatchedAndUnrecognizedTraceFields(t *testing.T) {
	ctx := t.Context()
	s := &control.Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(200000, 0) }}
	if err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		for _, id := range []string{"pending", "extended", "mismatched", "recent"} {
			tr := routing.Trace{At: 10, State: "FINISHED", RequestID: id, Plan: model.Hash("plan")}
			if id == "recent" {
				tr.ElapsedMS = 180000000
			}
			key := fmt.Sprintf("trace/team/site/%016d/%s", model.MaxInt-tr.At, id)
			tx.Put(key, tr)
			switch id {
			case "pending":
				tr.State = "HOLD"
			case "extended":
				tx.Put(key, struct {
					routing.Trace
					Unsettled bool
				}{tr, true})
			case "mismatched":
				tr.Plan = model.Hash("other")
			}
			tx.Put("request/team/site/"+id, struct {
				Hash  string
				Trace routing.Trace
			}{model.Hash(id), tr})
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	options := Options{Directory: t.TempDir(), Tenant: "team", Scope: "site", Days: 1}
	if n, err := ArchiveTraces(ctx, s, options); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}
