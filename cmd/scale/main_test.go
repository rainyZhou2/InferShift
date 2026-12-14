package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"infershift/internal/model"
	"infershift/internal/partitionplan"
)

func TestSyntheticScaleAndLedger(t *testing.T) {
	for factor := 1; factor <= 3; factor++ {
		shape := scale(factor)
		if shape.Regions != 20*factor || shape.Clusters != 100*factor || shape.Pools != 2000*factor || shape.GPUs != 80000*factor || shape.Requests != 100000*factor {
			t.Fatal(shape)
		}
	}
	shape := dimensions{Regions: 2, Clusters: 6, Pools: 36, GPUs: 144, Requests: 1800}
	in := synthetic(shape, 0)
	if !in.Bundle.Binds(in.Request) || len(in.Bundle.Snapshot.Pools) != 36 || len(in.Bundle.Snapshot.Sources) != 36 {
		t.Fatal("incomplete topology")
	}
	var nodes int
	for k := range in.Bundle.Snapshot.Graph {
		if len(k) > 4 && k[:4] == "gpu-" {
			nodes++
		}
	}
	if nodes != shape.GPUs {
		t.Fatal(nodes)
	}
	result := partitionplan.Evaluate(t.Context(), in, time.Unix(in.Bundle.Snapshot.AsOf, 0), 3)
	if result.Verdict != "CANDIDATE" || len(result.Shards) != 6 || result.Assigned["chat"] != 1800 || result.Unassigned["chat"] != 0 {
		t.Fatal(result.Verdict, result.Reason, result.Assigned)
	}
	partial := synthetic(shape, 5)
	result = partitionplan.Evaluate(t.Context(), partial, time.Unix(in.Bundle.Snapshot.AsOf, 0), 3)
	if result.Assigned["chat"] != 250 || result.Unassigned["chat"] != 1550 {
		t.Fatal(result)
	}
}
func TestReplayFrozenFileAndDeadline(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.json")
	in := synthetic(dimensions{Regions: 1, Clusters: 2, Pools: 4, GPUs: 12, Requests: 200}, 0)
	if err := os.WriteFile(path, model.Canonical(in), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run(t.Context(), []string{"-input", path, "-rounds", "3", "-details"}, &out); err != nil {
		t.Fatal(err)
	}
	var r report
	if err := json.Unmarshal(out.Bytes(), &r); err != nil || r.Samples != 3 || r.Status != "CANDIDATE" || r.Result == nil || r.Result.Assigned["chat"] != 200 || r.Synthetic != nil || r.P95MS < r.P50MS {
		t.Fatal(err, r)
	}
	for _, args := range [][]string{{"-workers", "0"}, {"-factor", "4"}, {"-duration", "25h"}, {"-deadline", "31s"}, {"-input", path, "-factor", "2"}, {"-input", path, "-deadline", "1ns"}} {
		out.Reset()
		if err := run(t.Context(), args, &out); err == nil {
			t.Fatal("invalid or timed out", args)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(ctx, []string{"-input", path, "-duration", "24h"}, &out); err == nil {
		t.Fatal("ignored cancellation")
	}
}

func TestQuantileNearestRank(t *testing.T) {
	var h histogram
	for i := 1; i <= 100; i++ {
		h.add(time.Duration(i) * time.Millisecond)
	}
	if h.percentile(50) != 50 || h.percentile(95) != 95 || h.percentile(99) != 99 {
		t.Fatal("percentile mismatch")
	}
}

func TestAcceleratedDayRecoveryAndDrift(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), []string{"-simulate-day", "-workers", "4"}, &out); err != nil {
		t.Fatal(err)
	}
	var r struct {
		SimulatedSeconds, Windows, Full, Reduced, ExpectedUnknown, Recoveries, PhysicalGPUs int
		Evidence                                                                            string
	}
	if err := json.Unmarshal(out.Bytes(), &r); err != nil || r.SimulatedSeconds != 86400 || r.Windows != 288 || r.Full != 251 || r.Reduced != 31 || r.ExpectedUnknown != 6 || r.Recoveries != 5 || r.PhysicalGPUs != 0 || !model.Digest.MatchString(r.Evidence) {
		t.Fatal(err, r)
	}
}

func TestDayScaleFlagIsExplicit(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), []string{"-day-scale"}, &out); err == nil || err.Error() != "day-scale requires simulate-day" {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(ctx, []string{"-day-scale", "-simulate-day"}, &out); err != context.Canceled {
		t.Fatal(err)
	}
}
