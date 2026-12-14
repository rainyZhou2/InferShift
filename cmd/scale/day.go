package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"infershift/internal/model"
	"infershift/internal/partitionplan"
)

type dayReport struct {
	Synthetic                                                                           dimensions
	SimulatedSeconds, Windows, Full, Reduced, ExpectedUnknown, Recoveries, PhysicalGPUs int
	ElapsedMS                                                                           int64
	Evidence                                                                            string
}

// Each tick reconstructs independent, fresh source evidence. No wall-clock
// waiting, leases, traffic generators or live infrastructure are involved.
func simulateDay(ctx context.Context, workers int, deadline time.Duration, shape dimensions, out io.Writer) error {
	start := time.Now()
	report := dayReport{Synthetic: shape}
	recovering := false
	for tick := range 288 {
		if err := ctx.Err(); err != nil {
			return err
		}
		in := synthetic(report.Synthetic, 0)
		b := &in.Bundle
		s := &b.Snapshot
		s.AsOf += int64(tick) * 300
		s.Revision += int64(tick)
		for id, origin := range s.Sources {
			origin.Watermark = s.AsOf
			origin.Sequence = s.Revision
			origin.Digest = model.Hash([]any{origin.Digest, s.Revision, s.AsOf})
			s.Sources[id] = origin
		}
		b.Calibration.Until = s.AsOf + 300
		expected := int64(shape.Requests)
		switch {
		case tick >= 48 && tick < 60:
			in.Request.Failed = append(in.Request.Failed, "cluster-000")
			expected -= int64(shape.Requests / shape.Clusters)
		case tick >= 96 && tick < 102:
			b.Calibration.Binding = model.Hash("stale-deployment")
			expected = 0
		case tick >= 144 && tick < 156:
			in.Request.Demand *= 2
		case tick == 216:
			in.Request.Demand *= 3
		case tick >= 252 && tick < 258:
			share := in.Shares["link-region-000"]["cluster-000"]
			share.Used, share.Ceiling = share.Share, share.Share
			in.Shares["link-region-000"]["cluster-000"] = share
			expected -= int64(shape.Requests / shape.Clusters)
		}
		s.UpstreamRPS = in.Request.Demand
		b.Policy.Classes[0].Demand = in.Request.Demand
		in.Request.Snapshot, in.Request.Policy, in.Request.Calibration = model.Hash(*s), model.Hash(b.Policy), model.Hash(b.Calibration)
		job, stop := context.WithTimeout(ctx, deadline)
		r := partitionplan.Evaluate(job, in, time.Unix(s.AsOf, 0), workers)
		err := job.Err()
		stop()
		if err != nil {
			return err
		}
		if expected == 0 {
			if r.Verdict != "UNKNOWN" || r.Reason != "unverified-topology" || len(r.Shards) != 0 || len(r.Charges) != 0 {
				return fmt.Errorf("window %d accepted drift", tick)
			}
			report.ExpectedUnknown++
		} else {
			if r.Verdict != "CANDIDATE" || r.Assigned["chat"] != expected || r.Unassigned["chat"] != in.Request.Demand-expected {
				return fmt.Errorf("window %d failed conservation or recovery", tick)
			}
			if expected == in.Request.Demand {
				report.Full++
				if recovering {
					report.Recoveries++
				}
			} else {
				report.Reduced++
			}
		}
		recovering = expected != in.Request.Demand
		report.Windows++
		report.SimulatedSeconds += 300
		report.Evidence = model.Hash([]any{report.Evidence, tick, in.Request, r})
	}
	report.ElapsedMS = time.Since(start).Milliseconds()
	return json.NewEncoder(out).Encode(report)
}
