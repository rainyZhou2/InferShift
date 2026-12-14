"""End-to-end recovery export from a temporary member using the production Go store."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from tools import recovery_export, restore


ROOT = Path(__file__).resolve().parents[1]

# Keep fixture source and generated data outside the checkout. LocalEtcd
# chooses fresh loopback ports and cleans up its own process via t.Cleanup.
FIXTURE = r'''package store_test

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	client "go.etcd.io/etcd/client/v3"
	"infershift/internal/authority"
	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/recovery"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestDetachedExport(t *testing.T) {
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db := testutil.LocalEtcd(t, os.Getenv("ETCD_BIN"))("control").(store.Etcd)
	db.Prefix = "/infershift/control/v1/"
	_, err := db.Client.Put(ctx, db.Prefix+"ledger/stale", `{"Used":7}`)
	must(err)
	_, err = db.Client.Put(ctx, db.Prefix+"ledger/gpu", `{"Used":99}`)
	must(err)
	large := make([]byte, 1300000)
	_, err = rand.Read(large)
	must(err)
	limits := []model.Limit{
		{Ingress: "east", Pool: "a", Class: "chat", RPS: 2, Retry: 1, InFlight: 7},
		{Ingress: "west", Pool: "b", Class: "chat", RPS: 3, InFlight: 4},
	}
	p := control.Plan{
		ID: "p", Domain: "team/chat/", State: "RESERVED", Version: 3, Reserved: true,
		QuotaTracked: true, Request: model.Evaluation{AtomicShards: true},
		Decision: model.Decision{AtomicDigest: model.Hash("group"), PlanID: "p", Steps: []model.Step{{Limits: limits}}},
		Policy:   planner.Policy{Regional: map[string]string{"east": "x", "west": "y"}},
		Charges:  map[string]int64{"gpu": 1},
		Config:   map[string]string{"private": hex.EncodeToString(large)},
	}
	must(store.Update(ctx, db, func(tx *store.Tx) error {
		for _, limit := range limits {
			cmd := authority.Payload{
				ID: limit.Ingress, Audience: limit.Ingress, Trust: 5, Epoch: 6, Seq: 8, KeyID: "old",
				Plan: model.Hash(p.Decision), Resources: model.Hash(p.Charges), Limits: []model.Limit{limit},
			}
			p.Commands = append(p.Commands, cmd)
			tx.Put("fences/"+limit.Route(), map[string]any{"Owner": "team/chat/p", "Epoch": 6, "Seq": 8})
			tx.Put("managed/team/chat/"+limit.Ingress+"/0", p.ID)
		}
		tx.Put("atomic-intents/team/chat/p/east", p.Commands)
		tx.Put("plans/team/chat/p", p)
		tx.Put("reserved/team/chat/p", control.Summary{ID: "p", Version: 3, State: p.State})
		tx.Put("used/team/chat/", map[string]int{"RPS": 6, "InFlight": 11})
		tx.Put("ledger/gpu", planner.Budget{Used: 1, Ceiling: 3})
		tx.Delete("ledger/stale")
		return nil
	}))
	rows, err := db.Client.Get(ctx, "/infershift/", client.WithPrefix())
	must(err)
	chunked := false
	for _, kv := range rows.Kvs {
		if string(kv.Key) == db.Prefix+"plans/team/chat/p" {
			chunked = bytes.HasPrefix(kv.Value, []byte("\x00b1"))
		}
	}
	if !chunked {
		t.Fatal("expected multipart plan")
	}
	out := os.Getenv("RECOVERY_OUTPUT")
	data, err := json.Marshal(rows)
	must(err)
	must(os.WriteFile(filepath.Join(out, "dump"), data, 0600))
	reader, err := db.Client.Snapshot(ctx)
	must(err)
	defer reader.Close()
	sum, err := recovery.Snapshot(reader, filepath.Join(out, "snapshot.db"))
	must(err)
	must(os.WriteFile(filepath.Join(out, "sum"), []byte(sum), 0600))
}
'''


class RecoveryEtcd(unittest.TestCase):
    @unittest.skipUnless(os.environ.get("ETCD_BIN") and shutil.which("etcdutl") and shutil.which("go"),
                         "requires ETCD_BIN, etcdutl and Go")
    def test_snapshot_export_and_isolated_restore(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixture = root / "fixture_test.go"
            fixture.write_text(FIXTURE)
            virtual = ROOT / "internal/store/detached_export_test.go"
            overlay = root / "overlay.json"
            overlay.write_text(json.dumps({"Replace": {str(virtual): str(fixture)}}))
            env = dict(os.environ, RECOVERY_OUTPUT=str(root))
            subprocess.run(["go", "test", "-count=1", "-timeout=60s", "-overlay", str(overlay),
                            "-run", "^TestDetachedExport$", "./internal/store"],
                           env=env, cwd=ROOT, timeout=180, check=True)
            db, dump = root / "snapshot.db", root / "dump"
            expected = (root / "sum").read_text()
            inventory = recovery_export.export(db, expected, dump, recovery_export.digest(dump.read_bytes()),
                                               "control", 5, "sha256:" + "a"*64)
            self.assertEqual(inventory["issues"], [])
            self.assertEqual(inventory["reserved"], ["team/chat/p"])
            self.assertEqual(inventory["routes"]["west/b/chat"]["order"], [5, 6, 8])
            self.assertEqual(inventory["fences"]["east/a/chat"]["owner"], "team/chat/p")
            self.assertNotIn("private", json.dumps(inventory))
            restore.stage(db, expected, root / "isolated")
            restore.match_revision(root / "isolated/member/snap/db", inventory["revision"])
