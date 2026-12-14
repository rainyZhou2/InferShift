package main

import (
	"fmt"

	"infershift/internal/model"
	"infershift/internal/partitionplan"
	"infershift/internal/planner"
)

type dimensions struct {
	Regions, Clusters, Pools, GPUs, Requests int
}

func scale(factor int) dimensions {
	return dimensions{Regions: 20 * factor, Clusters: 100 * factor, Pools: 2000 * factor, GPUs: 80000 * factor, Requests: 100000 * factor}
}

// synthetic is isolated from the serving binaries. The demand represents one
// virtual second of aggregated traffic, with no inference calls or GPU access.
func synthetic(shape dimensions, affected int) partitionplan.Input {
	const at int64 = 1800000000
	n := int64(shape.Requests)
	s := planner.Snapshot{
		Revision: 1, AsOf: at, SkewMS: 10, UpstreamRPS: n, Complete: true, SourceLost: true, ColdFallback: true,
		Sources: map[string]planner.Origin{}, Graph: map[string][]string{"source": {}}, Resources: map[string]planner.Resource{},
		Scenarios: []planner.Scenario{{Name: "cold", Failed: []string{}, DeratePermille: map[string]int64{}}},
	}
	in := partitionplan.Input{Existing: map[string]planner.Budget{"policy/local/scale": {}}, Shares: map[string]map[string]planner.Budget{}}
	zones := []string{}
	for i := range shape.Regions {
		region := fmt.Sprintf("region-%03d", i)
		zones = append(zones, region)
		link := "link-" + region
		s.Graph[region] = []string{}
		s.Graph[link] = []string{region}
		s.Resources[link] = planner.Resource{Kind: "LINK", Partition: model.Hash([]any{"synthetic", shape, region}), Capacity: n / int64(shape.Regions) * 1024}
		in.Shares[link] = map[string]planner.Budget{}
	}
	for i := range shape.Clusters {
		zone := zones[i*shape.Regions/shape.Clusters]
		link := "link-" + zone
		cluster := fmt.Sprintf("cluster-%03d", i)
		s.Graph[cluster] = []string{zone}
		in.Shares[link][cluster] = planner.Budget{Partition: s.Resources[link].Partition, Share: n / int64(shape.Clusters) * 1024}
		for j := i * shape.Pools / shape.Clusters; j < (i+1)*shape.Pools/shape.Clusters; j++ {
			id := fmt.Sprintf("pool-%04d", j)
			p := planner.Pool{ID: id, Ingress: cluster, Zone: zone, Model: "chat", Adapter: "base", Key: "profile", Config: "config", Healthy: affected == 0 || j < affected, Warm: true, Canary: true, Resources: []string{link}, Prefix: map[string][]planner.Block{}}
			s.Graph[id] = []string{}
			for m := j * shape.GPUs / shape.Pools; m < (j+1)*shape.GPUs/shape.Pools; m++ {
				gpu := fmt.Sprintf("gpu-%06d", m)
				s.Graph[gpu] = []string{cluster}
				s.Graph[id] = append(s.Graph[id], gpu)
			}
			for _, kind := range []string{"PREFILL", "DECODE", "KV"} {
				key := id + fmt.Sprintf("-%d", len(p.Resources))
				p.Resources = append(p.Resources, key)
				s.Graph[key] = []string{id}
				s.Resources[key] = planner.Resource{Kind: kind, Capacity: 1000000000}
				in.Existing[key] = planner.Budget{}
			}
			in.Existing["pool-rate/"+id] = planner.Budget{}
			s.Sources[id] = planner.Origin{Cluster: cluster, Binding: model.Hash([]string{cluster, id, "gen-1"}), Digest: model.Hash(p), Generation: 1, Sequence: 1, Watermark: at}
			s.Pools = append(s.Pools, p)
		}
	}
	s.Baseline = model.Hash(s.Graph)
	p := planner.Policy{Revision: 1, AgeSec: 300, MaxSkewMS: 100, HoldSec: 30, TTFTms: 1000, TPOTms: 50, MinSamples: 100, MaxRPS: n, Classes: []planner.Class{{Name: "chat", Adapter: "base", Session: "new", Models: []string{"chat"}, Zones: zones, Priority: 2, Demand: n, Input: 512, Output: 64}}}
	c := planner.Calibration{Revision: 1, Until: at + 300, Binding: s.CalibrationBinding(), Profiles: map[string]planner.Profile{"profile": {MaxInput: 1024, MaxOutput: 512, MaxRPS: 51, ErrorRPS: 1, TTFTms: 250, TPOTms: 15, KVBytes: 1048576, WireBytes: 1024, JointCost: 1}}}
	in.Bundle = planner.Bundle{Tenant: "local", Scope: "scale", Snapshot: s, Policy: p, Calibration: c}
	in.Request = model.Evaluation{RequestID: "scale", Scope: "scale", Snapshot: model.Hash(s), Policy: model.Hash(p), Calibration: model.Hash(c), Failed: []string{"source"}, Demand: n, Horizon: 300, Mode: "Replay", Seed: 42}
	return in
}
