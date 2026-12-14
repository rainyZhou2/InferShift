package insights

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/partitionplan"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/transport"
)

// Exactly one source per review. Imported data never selects a database key.
type PartitionRequest struct {
	RequestID  string
	Input      *partitionplan.Input `json:",omitempty"`
	Evaluation *model.Evaluation    `json:",omitempty"`
}
type PartitionReport struct {
	RequestID, Requester, Origin, Verdict, Reason, FrozenDigest, ResultDigest string
	Created, AsOf, Demand                                                     int64
	Pools, Shards                                                             int
	Assigned, Unassigned, Interrupted                                         map[string]int64
}

func reviewPartitions(ctx context.Context, s *control.Service, a control.Identity, x PartitionRequest) (PartitionReport, error) {
	if !canRun(a) {
		return PartitionReport{}, model.Fail(403, "forbidden")
	}
	if (x.Input == nil) == (x.Evaluation == nil) {
		return PartitionReport{}, model.Fail(400, "single-source-required")
	}
	return once(ctx, s, a, "partitions", x.RequestID, x, func(tx *store.Tx) (PartitionReport, error) {
		now := s.Now()
		at := now
		var in partitionplan.Input
		report := PartitionReport{RequestID: x.RequestID, Requester: a.Subject, Origin: "CATALOG", Created: now.Unix()}
		if x.Input != nil {
			in = *x.Input
			report.Origin = "IMPORTED"
			at = time.Unix(in.Bundle.Snapshot.AsOf, 0)
		} else {
			in.Request = *x.Evaluation
			if in.Request.Scope != a.Scope || in.Request.RequestID != x.RequestID {
				return report, model.Fail(400, "scope-or-key-mismatch")
			}
			_, b, err := s.Current(ctx, a)
			if err != nil {
				return report, err
			}
			if !b.Binds(in.Request) {
				return report, model.Fail(409, "changed-catalog")
			}
			in.Bundle = b
			in.Existing, err = s.FrozenBudgets(ctx, b)
			if err != nil {
				return report, err
			}
		}
		if !in.Request.Valid() || (in.Request.Mode != "Replay" && in.Request.Mode != "Advisory") {
			return report, model.Fail(400, "read-only-review")
		}
		r := partitionplan.Evaluate(ctx, in, at, 4)
		if err := ctx.Err(); err != nil {
			return report, err
		}
		report.AsOf = in.Bundle.Snapshot.AsOf
		report.Pools = len(in.Bundle.Snapshot.Pools)
		report.Verdict, report.Reason = r.Verdict, r.Reason
		report.FrozenDigest, report.ResultDigest = r.FrozenDigest, model.Hash(r)
		report.Shards, report.Demand = len(r.Shards), in.Request.Demand
		report.Assigned, report.Unassigned, report.Interrupted = r.Assigned, r.Unassigned, r.Interrupted
		if len(model.Canonical(report)) > 64<<10 {
			return report, model.Fail(400, "oversized-report")
		}
		tx.Put(fmt.Sprintf("partition-report/%s%016d/%s", platform.Domain(a), model.MaxInt-report.Created, x.RequestID), report)
		return report, nil
	})
}
func partitionHistory(ctx context.Context, s *control.Service, a control.Identity) ([]PartitionReport, error) {
	keys, err := s.DB.Scan(ctx, "partition-report/"+platform.Domain(a), "", 10)
	if err != nil {
		return nil, err
	}
	rows, err := store.Many[PartitionReport](ctx, s.DB, "", keys)
	if err != nil {
		return nil, err
	}
	out := []PartitionReport{}
	for _, k := range keys {
		if v, ok := rows[k]; ok {
			out = append(out, v)
		}
	}
	return out, nil
}

// Reserve the memory/CPU slot before reading or normalizing a large JSON document.
func registerPartitions(mux *http.ServeMux, s *control.Service) {
	slot := make(chan struct{}, 1)
	mux.HandleFunc("POST /v1/insights/partitions", func(w http.ResponseWriter, r *http.Request) {
		a := platform.Identity(r)
		key := r.Header.Get("Idempotency-Key")
		if !canRun(a) {
			transport.Error(w, key, model.Fail(403, "forbidden"))
			return
		}
		if len(r.Header.Values("Idempotency-Key")) != 1 || !model.ID.MatchString(key) {
			transport.Error(w, key, model.Fail(400, "invalid-key"))
			return
		}
		select {
		case slot <- struct{}{}:
			defer func() { <-slot }()
		default:
			transport.Error(w, key, model.Fail(429, "review-busy"))
			return
		}
		var x PartitionRequest
		if err := transport.LimitedBody(w, r, &x, 8<<20); err != nil {
			transport.Error(w, key, err)
			return
		}
		if key != x.RequestID {
			transport.Error(w, key, model.Fail(400, "key-mismatch"))
			return
		}
		v, err := reviewPartitions(r.Context(), s, a, x)
		if err != nil {
			transport.Error(w, key, err)
			return
		}
		transport.JSON(w, 200, v)
	})
}
