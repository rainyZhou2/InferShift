package compute

import (
	"regexp"
	"slices"
	"strings"

	"infershift/internal/compute/engine"
	"infershift/internal/compute/workload"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
)

const (
	Freshness      = workload.Freshness
	MaxReplicas    = 256
	MaxDeployments = 128
)

type Header struct {
	RequestID string
	Version   int64
}
type Permit struct {
	Cloud string `json:",omitempty"`
	Header
	UID    string
	Config fleet.Config
	Rules  fleet.Thresholds
}
type Enrollment struct {
	Header
	Cluster, UID string
}
type Result struct {
	ID, State string
	Version   int64
}
type Device struct {
	UUID, SKU, NUMA, MIG, Parent string
	NVLink                       []string
	MemoryMiB, UsedMiB, Util     int64
	Healthy                      bool
}
type Node struct {
	MIGAllocatable  map[string]int64 `json:",omitempty"`
	Product         string           `json:",omitempty"`
	UID, Name, Zone string
	Ready           bool
	GPUs, DevicesAt int64
	Devices         []Device
}
type Inventory struct {
	Site *engine.Site `json:",omitempty"`
	Header
	UID, Cluster string
	At           int64
	Nodes        []Node
	Readbacks    []Readback
}
type Host struct {
	Name, Zone       string
	Units, MemoryMiB int64
	NUMA, NVLink     bool
}
type Hardware struct {
	Hosts                     []Host  `json:",omitempty"`
	MIG                       string  `json:",omitempty"`
	FreeBins                  []int64 `json:",omitempty"`
	PlacementBlocked          bool    `json:",omitempty"`
	SKU                       string
	MemoryMiB, GPUs, Reserved int64
	Bins                      []int64
}
type Artifact = workload.Artifact
type Scaling = workload.Scaling
type Spec = workload.Spec
type Intent = workload.Intent
type Readback = workload.Readback
type Release = workload.Release

type Publication struct {
	Header
	Artifact Artifact
}
type Deployment struct {
	Header
	ClusterGeneration int64
	Spec              Spec
}
type PromotionCriteria = workload.PromotionCriteria
type Mutation struct {
	Peer        string             `json:",omitempty"`
	PeerVersion int64              `json:",omitempty"`
	Criteria    *PromotionCriteria `json:",omitempty"`
	Header
	ID, Action string
	Value      int64
}
type Assignment struct {
	PodHosts                    map[string]map[string]int64 `json:",omitempty"`
	DeviceHash                  string                      `json:",omitempty"`
	DrainPending                bool                        `json:",omitempty"`
	Pending                     map[string]Growth           `json:",omitempty"`
	Revisions, Changed, Weights map[string]int64            `json:",omitempty"`
	Generation                  int64
	UID, Pool, State            string
	Intents                     []Intent
	Reserved                    map[string]int64
}
type Snapshot struct {
	ScalePlans     []ScaleAdvice     `json:",omitempty"`
	DeviceConflict bool              `json:",omitempty"`
	DeviceHash     string            `json:",omitempty"`
	OwnerEpoch     int64             `json:",omitempty"`
	Pending        map[string]Growth `json:",omitempty"`

	Principals                                                            map[string]Principal                 `json:",omitempty"`
	Site                                                                  *engine.Site                         `json:",omitempty"`
	Windows                                                               map[string]platform.DeploymentWindow `json:",omitempty"`
	Cluster, UID, Source                                                  string
	Generation, At, Nodes, GPUs, Healthy, UsedMiB, MemoryMiB, DeviceUntil int64
	Hardware                                                              []Hardware
	Releases                                                              []Release
}
type Dashboard struct {
	Clusters                       []Snapshot
	Artifacts                      []Artifact
	Engines                        []engine.Profile
	UsedGPUs, QuotaGPUs, Freshness int64
}

var (
	label    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,61}[A-Za-z0-9]$|^[A-Za-z0-9]$`)
	deviceID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9./_-]{0,127}$`)
)

func validArtifact(a Artifact) bool {
	if a.WeightsDigest != "" || a.TokenizerDigest != "" || a.RuntimeVersion != "" {
		if !engine.ValidVersion(a.RuntimeVersion) || !model.Digest.MatchString(a.WeightsDigest) || !model.Digest.MatchString(a.TokenizerDigest) {
			return false
		}
	}
	_, ok := engine.Lookup(a.Engine)
	return ok && model.ID.MatchString(a.Model) && label.MatchString(a.Version) && engine.ValidImage(a.Image)
}
func validSpec(s Spec) bool {
	if s.MIG != "" && (!validProfile(s.MIG) || s.Parallel != 1 || s.NodesPerReplica != 0 || s.Topology != "") ||
		s.Zone != "" && !label.MatchString(s.Zone) || s.MinMemoryMiB < 0 || s.MinMemoryMiB > 1<<26 ||
		!slices.Contains([]string{"", "NUMA", "NVLINK", "NUMA_NVLINK"}, s.Topology) {
		return false
	}
	if !model.ID.MatchString(s.ID) || !model.ID.MatchString(s.Cluster) || !model.ID.MatchString(s.Model) || !label.MatchString(s.SKU) || !label.MatchString(s.Version) || !slices.Contains([]string{"unified", "prefill", "decode"}, s.Stage) || s.Parallel < 1 || s.Parallel > 64 || s.Replicas < 1 || s.Replicas > MaxReplicas {
		return false
	}
	if s.NodesPerReplica != 0 && (s.NodesPerReplica < 2 || s.NodesPerReplica > 8 || s.Parallel%s.NodesPerReplica != 0 || s.Replicas != 1 || s.Auto != (Scaling{})) {
		return false
	}
	a := s.Auto
	if s.MinReadySec < 0 || s.MinReadySec > 86400 || a.Priority < 0 || a.Priority > 100 || a.TargetActive < 0 || a.TargetActive > 1e6 || a.MaxStep < 0 || a.MaxStep > MaxReplicas {
		return false
	}
	if a.PrewarmAt != 0 || a.PrewarmUntil != 0 || a.PrewarmReplicas != 0 {
		if a.PrewarmAt < 1 || a.PrewarmUntil <= a.PrewarmAt || a.PrewarmUntil > model.MaxInt || a.PrewarmReplicas < a.Min || a.PrewarmReplicas > a.Max {
			return false
		}
	}
	return a == (Scaling{}) || a.Min >= 1 && a.Min <= s.Replicas && a.Max >= s.Replicas && a.Max <= MaxReplicas && a.TargetQueue >= 1 && a.TargetQueue <= 1e6 && a.CooldownSec >= 30 && a.CooldownSec <= 86400
}
func (s Snapshot) until(c fleet.Cluster) int64 {
	return min(s.At+Freshness, s.DeviceUntil, c.Latest().At+fleet.Freshness)
}
func (s Snapshot) fresh(c fleet.Cluster, now int64) bool {
	return !s.DeviceConflict && c.State == "ACTIVE" && c.Ready(now) && s.Cluster == c.ID && s.Generation == generation(c) && s.Source == c.Source && s.At > 0 && s.At <= now && now < s.until(c) && s.GPUs == c.Latest().GPUs
}
func generation(c fleet.Cluster) int64 {
	if c.Generation == 0 {
		return c.Version
	}
	return c.Generation
}
func (s Snapshot) find(id string) *Release {
	for i := range s.Releases {
		if s.Releases[i].Spec.ID == id {
			return &s.Releases[i]
		}
	}
	return nil
}
func (s Snapshot) hardware(sku string) *Hardware {
	for i := range s.Hardware {
		if s.Hardware[i].key() == sku {
			return &s.Hardware[i]
		}
	}
	return nil
}
func sameGroup(a, b Spec) bool {
	return a.Cluster == b.Cluster && a.Stage == b.Stage && a.Model == b.Model
}
func dnsName(id string) bool { return model.ID.MatchString(id) && !strings.HasSuffix(id, "-") }

func ServiceName(id string) string { return "is-" + model.Hash(id)[7:31] }
