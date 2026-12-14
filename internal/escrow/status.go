package escrow

import (
	"context"
	"errors"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
	"strings"
)

type Statement struct {
	Cell, Resource, Partition, Next string
	Epoch, Total, Used, Share       int64
	Entries                         []Line
}
type Line struct {
	ID, From, To, Direction, Batch string
	Units                          int64
}

func Status(ctx context.Context, db store.Backend, name, partition, after string) (Statement, error) {
	var out Statement
	prefix := "escrow/transfer/" + name + "/"
	if after != "" {
		a, b, ok := strings.Cut(after, "/")
		if !ok || !model.ID.MatchString(a) || !model.ID.MatchString(b) {
			return out, model.Fail(400, "invalid-cursor")
		}
		after = prefix + after
	}
	if !model.ID.MatchString(name) || !model.Digest.MatchString(partition) {
		return out, model.Fail(409, "partition-unavailable")
	}
	var err error
	for range 3 {
		initial, e := db.Get(ctx, "ledger/"+name)
		if e != nil {
			return out, e
		}
		keys, e := db.Scan(ctx, prefix, after, 41)
		if e != nil {
			return out, e
		}
		out = Statement{Resource: name, Partition: partition, Entries: []Line{}}
		if len(keys) > 40 {
			keys = keys[:40]
			out.Next = strings.TrimPrefix(keys[39], prefix)
		}
		err = store.Update(ctx, db, func(tx *store.Tx) error {
			out.Entries = out.Entries[:0]
			var l local
			if err := tx.Read("escrow/manifest/"+name, &l); err != nil {
				return err
			}
			var b planner.Budget
			if err := tx.Read("ledger/"+name, &b); err != nil {
				return err
			}
			if l.Manifest.Resource != name || model.Hash(l.Manifest) != partition || b.Partition != partition || b.Used > b.Share || b.Share > l.Manifest.Total {
				return model.Fail(409, "partition-conflict")
			}
			out.Cell, out.Epoch, out.Total, out.Used, out.Share = l.Cell, l.Manifest.Epoch, l.Manifest.Total, b.Used, b.Share
			for _, k := range keys {
				var entry Transfer
				if err := tx.Read(k, &entry); err != nil {
					return err
				}
				x := entry.Move
				if x.Partition != partition || x.Resource != name || x.To != l.Cell && x.From != l.Cell {
					return model.Fail(409, "partition-conflict")
				}
				dir := "DEBIT"
				if x.To == l.Cell {
					dir = "CREDIT"
				}
				out.Entries = append(out.Entries, Line{x.ID, x.From, x.To, dir, entry.Batch, x.Units})
			}
			return nil
		})
		if err != nil && !errors.Is(err, store.Conflict) {
			return out, err
		}
		latest, e := db.Get(ctx, "ledger/"+name)
		if e != nil {
			return out, e
		}
		if initial.Revision == latest.Revision && err == nil {
			return out, nil
		}
	}
	return Statement{}, store.Conflict
}
