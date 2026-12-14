// Command scale runs frozen read-only evaluations. It has no network clients.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"infershift/internal/model"
	"infershift/internal/partitionplan"
)

type report struct {
	Synthetic                                                *dimensions `json:",omitempty"`
	PhysicalGPUs, Workers, Samples, Shards, EligiblePools    int
	DemandRPS, AssignedRPS, UnassignedRPS, AttemptsRPS       int64
	ReplayAt, ElapsedMS, SetupMS, P50MS, P95MS, P99MS, MaxMS int64
	PeakSampledHeapBytes, AllocatedBytes                     uint64
	Status, Reason, FrozenDigest, ResultDigest               string
	Result                                                   *partitionplan.Result `json:",omitempty"`
}

type histogram struct {
	n    int64
	bins [30001]int64
}

func (h *histogram) add(elapsed time.Duration) {
	h.n++
	h.bins[min(30000, (elapsed+time.Millisecond-1).Milliseconds())]++
}

func (h *histogram) percentile(p int64) int64 {
	// Avoid sorting or retaining individual samples over long runs.
	rank := (h.n*p + 99) / 100
	for i, n := range h.bins {
		rank -= n
		if rank <= 0 {
			return int64(i)
		}
	}
	return 0
}

func readFile(path string) (partitionplan.Input, error) {
	var in partitionplan.Input
	f, err := os.Open(path)
	if err != nil {
		return in, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 64<<20+1))
	if err != nil {
		return in, err
	}
	if len(raw) > 64<<20 {
		return in, errors.New("input larger than 64 MiB")
	}
	return in, model.Decode(raw, &in)
}

func run(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("scale", flag.ContinueOnError)
	fullDay := fs.Bool("day-scale", false, "use 100 clusters, 2000 pools and 80000 logical devices in every simulate-day window")
	day := fs.Bool("simulate-day", false, "run 288 accelerated 5-minute fault and recovery windows")
	factor := fs.Int("factor", 1, "synthetic size multiplier from 1 to 3")
	affected := fs.Int("affected", 0, "number of available receiving pools, zero enables all")
	file := fs.String("input", "", "strict frozen JSON input instead of synthetic data")
	dump := fs.Bool("dump", false, "write a synthetic input to stdout without evaluating it")
	workers := fs.Int("workers", min(runtime.GOMAXPROCS(0), 8), "bounded solver parallelism")
	rounds := fs.Int("rounds", 1, "fixed repetitions when duration is zero")
	duration := fs.Duration("duration", 0, "repeat for up to 24h instead of a fixed count")
	deadline := fs.Duration("deadline", 30*time.Second, "per-evaluation timeout, at most 30s")
	details := fs.Bool("details", false, "include per-shard limits and charges")
	at := fs.Int64("at", 0, "frozen evaluation time in UTC seconds, zero uses snapshot AsOf")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *factor < 1 || *factor > 3 || *affected < 0 || *affected > scale(*factor).Pools || *workers < 1 || *workers > 64 || *rounds < 1 || *rounds > 10000 ||
		*duration < 0 || *duration > 24*time.Hour || *deadline <= 0 || *deadline > 30*time.Second || *at < 0 || *file != "" && (*factor != 1 || *affected != 0 || *dump) {
		return errors.New("invalid scale options")
	}
	if *fullDay && !*day {
		return errors.New("day-scale requires simulate-day")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if *day {
		if *file != "" || *affected != 0 || *factor != 1 || *dump || *details || *duration != 0 || *rounds != 1 || *at != 0 {
			return errors.New("simulate-day accepts only workers, deadline and day-scale")
		}
		shape := dimensions{Regions: 2, Clusters: 4, Pools: 40, GPUs: 1600, Requests: 2000}
		if *fullDay {
			shape = scale(1)
		}
		return simulateDay(ctx, *workers, *deadline, shape, out)
	}
	setup := time.Now()
	r := report{Workers: *workers}
	var in partitionplan.Input
	if *file != "" {
		input, err := readFile(*file)
		if err != nil {
			return err
		}
		in = input
	} else {
		shape := scale(*factor)
		r.Synthetic = &shape
		in = synthetic(shape, *affected)
	}
	if *dump {
		return json.NewEncoder(out).Encode(in)
	}
	for _, p := range in.Bundle.Snapshot.Pools {
		if p.Healthy {
			r.EligiblePools++
		}
	}
	r.ReplayAt = *at
	if r.ReplayAt == 0 {
		r.ReplayAt = in.Bundle.Snapshot.AsOf
	}
	r.DemandRPS = in.Request.Demand
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var h histogram
	r.SetupMS = time.Since(setup).Milliseconds()
	start := time.Now()
	var failure error
	for *duration == 0 && r.Samples < *rounds || *duration > 0 && time.Since(start) < *duration {
		if err := ctx.Err(); err != nil {
			failure = err
			break
		}
		job, cancel := context.WithTimeout(ctx, *deadline)
		begin := time.Now()
		result := partitionplan.Evaluate(job, in, time.Unix(r.ReplayAt, 0), *workers)
		elapsed := time.Since(begin)
		expired := job.Err() != nil || elapsed > *deadline
		cancel()
		if expired || result.Verdict == "UNKNOWN" {
			failure = errors.New("evaluation failed")
			r.Reason = result.Reason
			if expired {
				r.Reason = "timeout"
			}
			break
		}
		digest := model.Hash(result)
		if r.Samples == 0 {
			r.Status = result.Verdict
			r.FrozenDigest, r.ResultDigest = result.FrozenDigest, digest
			r.Shards = len(result.Shards)
			for _, n := range result.Assigned {
				r.AssignedRPS += n
			}
			for _, n := range result.Unassigned {
				r.UnassignedRPS += n
			}
			for _, shard := range result.Shards {
				for _, l := range shard.Limits {
					r.AttemptsRPS += l.RPS + l.Retry
				}
			}
			if *details {
				r.Result = &result
			}
		} else if digest != r.ResultDigest {
			failure = errors.New("non-deterministic replay")
			r.Reason = "result-drift"
			break
		}
		h.add(elapsed)
		r.Samples++
		r.MaxMS = max(r.MaxMS, (elapsed + time.Millisecond - 1).Milliseconds())
		runtime.ReadMemStats(&after)
		r.PeakSampledHeapBytes = max(r.PeakSampledHeapBytes, after.HeapAlloc)
		r.AllocatedBytes = after.TotalAlloc - before.TotalAlloc
	}
	r.ElapsedMS = time.Since(start).Milliseconds()
	r.P50MS, r.P95MS, r.P99MS = h.percentile(50), h.percentile(95), h.percentile(99)
	if failure != nil || r.Samples == 0 {
		r.Status, r.Result, r.AssignedRPS, r.AttemptsRPS, r.UnassignedRPS = "UNKNOWN", nil, 0, 0, r.DemandRPS
		if failure == nil {
			failure = errors.New("no complete samples")
		}
	}
	if err := json.NewEncoder(out).Encode(r); err != nil {
		return err
	}
	return failure
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stdout)
	cancel()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
