package store

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"time"
)

// BlobGC runs one bounded pass at a time per service replica.
type BlobGC struct {
	sweeps, failures, last         atomic.Int64
	candidates, pinned, referenced atomic.Int64
	conflicts, removed, chunks     atomic.Int64
}

func (g *BlobGC) Run(ctx context.Context, db Etcd) {
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	cursor := ""
	for ctx.Err() == nil {
		pass, cancel := context.WithTimeout(ctx, 45*time.Second)
		s, err := db.SweepBlobs(pass, cursor)
		cancel()
		g.candidates.Add(s.Candidates)
		g.pinned.Add(s.Pinned)
		g.referenced.Add(s.Referenced)
		g.conflicts.Add(s.Conflicts)
		g.removed.Add(s.Removed)
		g.chunks.Add(s.Chunks)
		if err == nil {
			cursor = s.Next
			g.last.Store(time.Now().Unix())
			g.sweeps.Add(1)
		} else if ctx.Err() == nil {
			g.failures.Add(1)
			slog.Warn("blob collection failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (g *BlobGC) WriteMetrics(w io.Writer) {
	for _, metric := range []struct {
		name  string
		value *atomic.Int64
	}{
		{"sweeps_total", &g.sweeps}, {"errors_total", &g.failures}, {"last_success_seconds", &g.last},
		{"candidates_total", &g.candidates}, {"pinned_total", &g.pinned}, {"referenced_total", &g.referenced},
		{"conflicts_total", &g.conflicts}, {"objects_removed_total", &g.removed}, {"chunks_removed_total", &g.chunks},
	} {
		fmt.Fprintf(w, "infershift_blob_gc_%s %d\n", metric.name, metric.value.Load())
	}
}
