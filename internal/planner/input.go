package planner

import (
	"slices"
	"time"

	"infershift/internal/model"
)

const (
	MaxPools         = 2000
	maxPoolResources = 16
)

type Bundle struct {
	Tenant, Scope string
	Snapshot      Snapshot
	Policy        Policy
	Calibration   Calibration
}

type Origin struct {
	Cluster, Binding, Digest        string
	Generation, Sequence, Watermark int64
}
type Snapshot struct {
	Baseline                            string            `json:",omitempty"`
	Sources                             map[string]Origin `json:",omitempty"`
	Revision, AsOf, SkewMS, UpstreamRPS int64
	Complete, SourceLost, ColdFallback  bool
	Graph                               map[string][]string
	Resources                           map[string]Resource
	Pools                               []Pool
	Scenarios                           []Scenario
}

type Resource struct {
	Partition                             string `json:",omitempty"`
	Kind                                  string
	Capacity, Protected, Pending, Backlog int64
}

type Pool struct {
	ID, Ingress, Zone, Model, Adapter, Key, Config string
	Healthy, Warm, Canary                          bool
	Resources                                      []string
	Prefix                                         map[string][]Block
}

type Block struct {
	Cache, Key    string
	Tokens, Until int64
	Confirmed     bool
}

type Scenario struct {
	Name                       string
	Failed                     []string
	DeratePermille             map[string]int64
	RetryPermille, RecoverySec int64
}

type Policy struct {
	Objective                                                                string            `json:",omitempty"`
	Upstream                                                                 string            `json:",omitempty"`
	AllowStatic                                                              bool              `json:",omitempty"`
	Regional                                                                 map[string]string `json:",omitempty"`
	Observer                                                                 string            `json:",omitempty"`
	Revision, AgeSec, MaxSkewMS, HoldSec, TTFTms, TPOTms, MinSamples, MaxRPS int64
	Guarded                                                                  bool
	Classes                                                                  []Class
}

type Class struct {
	PreferredModel                                 string `json:",omitempty"`
	MaxWaitSec                                     int64  `json:",omitempty"`
	Name, Adapter, Session                         string
	Models, Zones                                  []string
	Priority, Demand, Input, Output, RetryPermille int64
}

type Calibration struct {
	Binding         string `json:",omitempty"`
	Revision, Until int64
	Profiles        map[string]Profile
}

type Profile struct {
	MicrosPerAttempt                                                                     int64 `json:",omitempty"`
	MaxInput, MaxOutput, MaxRPS, ErrorRPS, TTFTms, TPOTms, KVBytes, WireBytes, JointCost int64
}

func ids(values ...string) bool {
	for _, v := range values {
		if !model.ID.MatchString(v) {
			return false
		}
	}
	return true
}

func positive(limit int64, vs ...int64) bool {
	for _, n := range vs {
		if n <= 0 || n > limit {
			return false
		}
	}
	return true
}

func (b Bundle) Binds(e model.Evaluation) bool {
	return e.Scope == b.Scope && model.Hash(b.Snapshot) == e.Snapshot && model.Hash(b.Policy) == e.Policy && model.Hash(b.Calibration) == e.Calibration
}

func (s Snapshot) CalibrationBinding() string {
	type deployment struct{ Model, Adapter, Profile, Config, Binding string }
	rows := map[string]deployment{}
	for _, p := range s.Pools {
		rows[p.ID] = deployment{p.Model, p.Adapter, p.Key, p.Config, s.Sources[p.ID].Binding}
	}
	return model.Hash(rows)
}
func (b Bundle) Drifted() bool {
	return b.Calibration.Binding != "" && b.Calibration.Binding != b.Snapshot.CalibrationBinding()
}
func (b Bundle) Until() int64 { return min(b.Snapshot.AsOf+b.Policy.AgeSec, b.Calibration.Until) }
func (b Bundle) Validate() string {
	s, p, c := b.Snapshot, b.Policy, b.Calibration
	if !ids(b.Tenant, b.Scope) ||
		!positive(model.MaxInt, s.Revision, s.AsOf, p.Revision, c.Revision, c.Until) ||
		s.SkewMS < 0 || p.MaxSkewMS < 0 || s.UpstreamRPS < 0 || s.UpstreamRPS > model.MaxInt ||
		len(s.Graph) == 0 ||
		len(s.Pools) == 0 ||
		len(s.Pools) > MaxPools ||
		len(s.Scenarios) == 0 ||
		len(s.Scenarios) > 32 ||
		len(p.Classes) == 0 ||
		len(p.Classes) > 64 {
		return "invalid-input"
	}
	if c.Binding != "" && !model.Digest.MatchString(c.Binding) {
		return "invalid-calibration"
	}
	if s.Baseline != "" || len(s.Sources) > 0 {
		if !model.Digest.MatchString(s.Baseline) || len(s.Sources) != len(s.Pools) {
			return "invalid-topology"
		}
		for _, pool := range s.Pools {
			o := s.Sources[pool.ID]
			if !ids(o.Cluster) || !model.Digest.MatchString(o.Binding) || !model.Digest.MatchString(o.Digest) || o.Sequence < 1 || o.Generation < 1 || o.Watermark < s.AsOf {
				return "invalid-topology"
			}
		}
	}
	if !slices.Contains([]string{"", "capacity", "cost", "latency"}, p.Objective) || !positive(3600, p.AgeSec, p.HoldSec) || !positive(60000, p.TTFTms, p.TPOTms) || !positive(1e8, p.MaxRPS, p.MinSamples) || p.MaxSkewMS > 1000 {
		return "invalid-policy"
	}
	if p.Upstream != "" && (!ids(p.Upstream) || p.Upstream == p.Observer || len(p.Regional) == 0) {
		return "invalid-upstream"
	}
	if (len(p.Regional) > 0 || p.Observer != "") && !ids(p.Observer) {
		return "invalid-observer"
	}
	for ingress, actor := range p.Regional {
		if !ids(ingress, actor) || actor == p.Observer || actor == p.Upstream {
			return "invalid-executor"
		}
	}
	if len(p.Regional) > 0 {
		for _, pool := range s.Pools {
			if p.Regional[pool.Ingress] == "" {
				return "missing-executor"
			}
		}
	}
	for id, deps := range s.Graph {
		if !ids(id) {
			return "invalid-topology"
		}
		for _, dep := range deps {
			if _, ok := s.Graph[dep]; !ok {
				return "missing-dependency"
			}
		}
	}
	if !acyclic(s.Graph) {
		return "cyclic-topology"
	}
	for k, r := range s.Resources {
		if _, ok := s.Graph[k]; !ok || r.Partition != "" && !model.Digest.MatchString(r.Partition) ||
			!slices.Contains([]string{"PREFILL", "DECODE", "LINK", "KV", "JOINT"}, r.Kind) ||
			min(r.Capacity, r.Pending, r.Protected, r.Backlog) < 0 ||
			max(r.Capacity, r.Pending, r.Protected, r.Backlog) > model.MaxInt ||
			r.Protected+r.Pending > model.MaxInt {
			return "invalid-resource"
		}
	}
	seen := map[string]bool{}
	for _, pool := range s.Pools {
		if !ids(pool.ID, pool.Ingress, pool.Zone, pool.Model, pool.Adapter, pool.Key, pool.Config) || seen[pool.ID] {
			return "invalid-pool"
		}
		seen[pool.ID] = true
		if _, ok := s.Graph[pool.ID]; !ok {
			return "missing-dependency"
		}
		kinds, keys := map[string]bool{}, map[string]bool{}
		for _, k := range pool.Resources {
			r, ok := s.Resources[k]
			if !ok || keys[k] {
				return "invalid-resource"
			}
			keys[k] = true
			kinds[r.Kind] = true
		}
		if !kinds["PREFILL"] || !kinds["DECODE"] || !kinds["LINK"] || !kinds["KV"] || len(keys) > maxPoolResources {
			return "missing-resource"
		}
		for name, chain := range pool.Prefix {
			if !ids(name) {
				return "invalid-prefix"
			}
			for _, block := range chain {
				if _, ok := s.Graph[block.Cache]; !ok || !ids(block.Key) || !positive(1e7, block.Tokens) {
					return "invalid-prefix"
				}
			}
		}
	}
	for key, h := range c.Profiles {
		if !ids(key) ||
			!positive(1e7, h.MaxInput, h.MaxOutput, h.MaxRPS) ||
			h.ErrorRPS > h.MaxRPS || h.ErrorRPS < 0 || h.MicrosPerAttempt < 0 || h.MicrosPerAttempt > 1e7 || p.Objective == "cost" && h.MicrosPerAttempt == 0 ||
			!positive(60000, h.TTFTms, h.TPOTms) ||
			!positive(1e12, h.KVBytes, h.WireBytes, h.JointCost) {
			return "invalid-calibration"
		}
	}
	seen = map[string]bool{}
	for _, a := range p.Classes {
		if !ids(a.Name, a.Adapter) ||
			!ids(a.Models...) ||
			!ids(a.Zones...) ||
			seen[a.Name] ||
			!positive(1e7, a.Input, a.Output, a.Demand) ||
			a.Priority < 0 || a.Priority > model.MaxInt || a.RetryPermille > 1000 || a.RetryPermille < 0 || a.MaxWaitSec < 0 || a.MaxWaitSec > 3600 ||
			a.PreferredModel != "" && (p.Objective == "" || !slices.Contains(a.Models, a.PreferredModel)) ||
			!slices.Contains([]string{"new", "replayable", "interrupted", "external-effect"}, a.Session) {
			return "invalid-class"
		}
		seen[a.Name] = true
	}
	seen = map[string]bool{}
	for _, x := range s.Scenarios {
		if !ids(x.Name) || seen[x.Name] || x.RetryPermille < 0 || x.RetryPermille > 1000 || x.RecoverySec < 0 || x.RecoverySec > 3600 {
			return "invalid-scenario"
		}
		seen[x.Name] = true
		for _, k := range x.Failed {
			if _, ok := s.Graph[k]; !ok {
				return "missing-dependency"
			}
		}
		for k, v := range x.DeratePermille {
			if _, ok := s.Resources[k]; !ok || v < 0 || v > 1000 {
				return "invalid-derating"
			}
		}
	}
	return ""
}

func (b Bundle) Check(e model.Evaluation, now time.Time) string {
	if !e.Valid() || !b.Binds(e) {
		return "version-mismatch"
	}
	if reason := b.Validate(); reason != "" {
		return reason
	}
	s, p := b.Snapshot, b.Policy
	if b.Drifted() {
		return "calibration-drift"
	}
	if !s.Complete || s.SkewMS > p.MaxSkewMS {
		return "incomplete-snapshot"
	}
	if now.Unix() < s.AsOf || now.Unix() >= b.Until() {
		return "stale-snapshot"
	}
	if s.SourceLost && (!s.ColdFallback || s.UpstreamRPS != e.Demand) {
		return "missing-source-bound"
	}
	if e.Mode == "Guarded" && (!p.Guarded || b.Until()-now.Unix() < p.VerificationSec() || e.Horizon < p.VerificationSec()) {
		return "guard-unavailable"
	}
	var demand int64
	for _, a := range p.Classes {
		demand += a.Demand
	}
	if demand != e.Demand {
		return "demand-mismatch"
	}
	for _, k := range e.Failed {
		if _, ok := s.Graph[k]; !ok {
			return "unknown-domain"
		}
	}
	return ""
}

func acyclic(graph map[string][]string) bool {
	color := map[string]int{}
	var visit func(string) bool
	visit = func(k string) bool {
		if color[k] != 0 {
			return color[k] == 2
		}
		color[k] = 1
		for _, p := range graph[k] {
			if !visit(p) {
				return false
			}
		}
		color[k] = 2
		return true
	}
	for k := range graph {
		if !visit(k) {
			return false
		}
	}
	return true
}

func FailureClosure(graph map[string][]string, failed []string) map[string]bool {
	children := map[string][]string{}
	for k, deps := range graph {
		for _, p := range deps {
			children[p] = append(children[p], k)
		}
	}
	lost := map[string]bool{}
	queue := slices.Clone(failed)
	for len(queue) > 0 {
		k := queue[0]
		queue = queue[1:]
		if lost[k] {
			continue
		}
		lost[k] = true
		queue = append(queue, children[k]...)
	}
	return lost
}
