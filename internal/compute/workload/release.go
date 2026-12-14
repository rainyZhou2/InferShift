package workload

import "infershift/internal/model"

const Freshness = 45

type Artifact struct {
	RuntimeVersion, WeightsDigest, TokenizerDigest string `json:",omitempty"`
	Model, Version, Engine, Image                  string
}
type Scaling struct {
	TargetActive, Priority, MaxStep          int64 `json:",omitempty"`
	PrewarmAt, PrewarmUntil, PrewarmReplicas int64 `json:",omitempty"`
	Min, Max, TargetQueue, CooldownSec       int64
}
type Spec struct {
	MinReadySec                             int64  `json:",omitempty"`
	MIG, Zone, Topology                     string `json:",omitempty"`
	MinMemoryMiB                            int64  `json:",omitempty"`
	Pack                                    bool   `json:",omitempty"`
	NodesPerReplica                         int64  `json:",omitempty"`
	ID, Cluster, Model, Version, Stage, SKU string
	Parallel, Replicas                      int64
	Auto                                    Scaling
}

func (s Spec) Nodes() int64 { return max(1, s.NodesPerReplica) }

func (s Spec) Key() string {
	if s.MIG != "" {
		return s.SKU + "/" + s.MIG
	}
	return s.SKU
}
func (s Spec) Resource() string {
	if s.MIG != "" {
		return "nvidia.com/mig-" + s.MIG
	}
	return "nvidia.com/gpu"
}
func (s Spec) Constrained() bool {
	return s.Pack || s.Zone != "" || s.Topology != "" || s.MinMemoryMiB > 0 || s.MIG != ""
}

type Intent struct {
	Hosts      []string `json:",omitempty"`
	Spec       Spec
	Artifact   Artifact
	Pool       string
	Generation int64
	Cancel     bool `json:",omitempty"`
}

func (i Intent) Digest() string { return model.Hash(i) }

type Readback struct {
	PodHosts                                 map[string]int64 `json:",omitempty"`
	VerifiedRanks                            int64            `json:",omitempty"`
	WeightsDigest, TokenizerDigest           string           `json:",omitempty"`
	RuntimeVersion                           string           `json:",omitempty"`
	ID, Digest, Issue                        string
	Generation, Ready, Actual, Active, Queue int64
	Warm, Measured                           bool
	Cleanup                                  string `json:",omitempty"`
}
type PromotionCriteria struct {
	MinRequests, MaxErrorBPS, MinJointBPS int64
}

type Release struct {
	Source           string             `json:",omitempty"`
	SourceGeneration int64              `json:",omitempty"`
	PriorRevision    int64              `json:",omitempty"`
	Criteria         *PromotionCriteria `json:",omitempty"`
	Intent
	Version, Reserved, Weight, Changed, ScaledAt, IdleWindows, HealthySince int64
	Prior, State, Service                                                   string
	Observed                                                                Readback
	Frozen                                                                  bool `json:",omitempty"`
}

func (r Release) Matched() bool {
	b := r.Observed
	if r.Spec.Replicas == 0 && !r.Idle() {
		return false
	}
	if r.Cancel && (r.Spec.Replicas != 0 || (b.Cleanup != "ABSENT" && b.Cleanup != "STOPPED")) {
		return false
	}
	return b.ID == r.Spec.ID && b.Generation == r.Generation && b.Digest == r.Intent.Digest() && b.Issue == "" && b.Actual == r.Spec.Replicas && b.Ready == b.Actual
}
func (r Release) Healthy() bool { return r.State != "WARMING" && r.HealthySince > 0 && r.Warmed() }
func (r Release) Warmed() bool {
	return r.Spec.Replicas > 0 && r.Matched() && r.Observed.Warm && r.Observed.Measured
}
func (r Release) Idle() bool {
	return r.Observed.Measured && r.Observed.Active == 0 && r.Observed.Queue == 0
}

func (r Release) Stopped() bool {
	return r.State == "STOPPED" && r.Generation > 0 && r.Spec.Replicas == 0 && r.Weight == 0 && r.Reserved == 0 && r.Matched() && r.Idle()
}
