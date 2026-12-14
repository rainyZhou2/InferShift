package compute

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

type Choice struct{ Cluster, SKU string }
type Job struct {
	Spec          Spec
	Alternatives  []Choice `json:",omitempty"`
	Priority      int64    `json:",omitempty"`
	Source        string   `json:",omitempty"`
	SourceVersion int64    `json:",omitempty"`
	Compact       bool     `json:",omitempty"`
}
type ScheduleRequest struct {
	Header
	Jobs   []Job
	Digest string `json:",omitempty"`
}
type Placement struct {
	Spec                                   Spec
	Hosts                                  []string
	ClusterGeneration                      int64
	DeviceHash                             string
	Source                                 string `json:",omitempty"`
	SourceGeneration                       int64  `json:",omitempty"`
	LargestBefore, LargestAfter, Fragments int64
	LargestAfterRelease                    int64 `json:",omitempty"`
}
type SchedulePlan struct {
	Digest     string
	Placements []Placement
	Units      int64
}

func (p SchedulePlan) revision() int64 { return 0 }

type siteState struct {
	Snapshot
	pool string
}

func loadSite(tx *store.Tx, d, id string, now int64) (siteState, error) {
	snap, err := snapshot(tx, d, id, now)
	if err != nil {
		return siteState{}, err
	}
	var c fleet.Cluster
	if err = tx.Read("fleet/"+d+id, &c); err != nil {
		return siteState{}, err
	}
	return siteState{snap, c.Pool}, nil
}
func deploymentArtifact(tx *store.Tx, d string, spec Spec) (Artifact, error) {
	var artifact Artifact
	var cluster string
	if err := optional(tx, "compute/id/"+d+spec.ID, &cluster); err != nil {
		return artifact, err
	}
	if cluster != "" {
		return artifact, model.Fail(409, "deployment-exists")
	}
	err := tx.Read("compute/model/"+d+spec.Model+"/"+spec.Version, &artifact)
	return artifact, err
}
func (s siteState) place(spec Spec, artifact Artifact, source string, sourceGeneration, now int64, excluded map[string]int64) (siteState, error) {
	if _, ok := ResolveRuntime(s.Site, artifact, spec); !ok {
		return s, model.Fail(409, "site-capability-required")
	}
	if len(s.Releases) >= MaxDeployments {
		return s, model.Fail(429, "deployment-limit")
	}
	r := Release{Service: ServiceName(spec.ID), Source: source, SourceGeneration: sourceGeneration, Intent: Intent{Spec: spec, Artifact: artifact, Pool: s.pool, Generation: 1}, Version: 1, Reserved: spec.Replicas * spec.Parallel, ScaledAt: now, Changed: now, State: "PENDING"}
	s.Hardware = slices.Clone(s.Hardware)
	h := s.hardware(spec.Key())
	if h == nil || !s.bindHostsExcept(&r.Intent, excluded) {
		return s, model.Fail(409, "insufficient-devices")
	}
	s.Releases = append(slices.Clip(s.Releases), r)
	h.Reserved += r.Reserved
	if !s.holdsAll() {
		return s, model.Fail(409, "insufficient-devices")
	}
	return s, nil
}

func saveDeployment(tx *store.Tx, d, requestID string, r Release) error {
	if err := reserve(tx, d, r.Reserved); err != nil {
		return err
	}
	if err := trackReference(tx, d, r.Artifact, requestID, 1); err != nil {
		return err
	}
	tx.Put("compute/id/"+d+r.Spec.ID, r.Spec.Cluster)
	if r.Spec.Auto.Max > 0 {
		tx.Put("compute/auto/"+d+r.Spec.Cluster, true)
	}
	return nil
}

func Preview(ctx context.Context, s *control.Service, a control.Identity, q ScheduleRequest) (SchedulePlan, error) {
	var out SchedulePlan
	if a.Role != "operator" {
		return out, model.Fail(403, "forbidden")
	}
	if q.Digest != "" {
		return out, model.Fail(400, "invalid-schedule")
	}
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var err error
		out, _, err = planSchedule(ctx, tx, platform.Domain(a), q, s.Now().Unix())
		return err
	})
	return out, err
}

func Schedule(ctx context.Context, s *control.Service, a control.Identity, q ScheduleRequest) (Result, error) {
	return write(ctx, s, a, q.Header, "SCHEDULE", q, func(tx *store.Tx, d string, now int64) (Result, error) {
		plan, sites, err := planSchedule(ctx, tx, d, q, now)
		if err != nil {
			return Result{}, err
		}
		if !model.Digest.MatchString(q.Digest) || q.Digest != plan.Digest {
			return Result{}, model.Fail(412, "stale-target")
		}
		for _, p := range plan.Placements {
			site := sites[p.Spec.Cluster]
			if err = saveDeployment(tx, d, q.RequestID, *site.find(p.Spec.ID)); err != nil {
				return Result{}, err
			}
			tx.Put("compute/cluster/"+d+p.Spec.Cluster, site.Snapshot)
		}
		tx.Put("compute/schedules/"+d+q.RequestID, plan)
		return Result{q.RequestID, "PENDING", 1}, nil
	})
}

func planSchedule(ctx context.Context, tx *store.Tx, d string, q ScheduleRequest, now int64) (SchedulePlan, map[string]siteState, error) {
	var result SchedulePlan
	invalid := model.Fail(400, "invalid-schedule")
	if !model.ID.MatchString(q.RequestID) || q.Version != 0 || len(q.Jobs) < 1 || len(q.Jobs) > 8 {
		return result, nil, invalid
	}
	jobs := slices.Clone(q.Jobs)
	seen, targets, sources := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, j := range jobs {
		if j.Compact && (j.Source == "" || len(jobs) != 1 || len(j.Alternatives) > 0) || j.Source != "" && sources[j.Source] {
			return result, nil, invalid
		}
		sources[j.Source] = true
		if !validSpec(j.Spec) || !dnsName(j.Spec.ID) || seen[j.Spec.ID] || j.Priority < 0 || j.Priority > 100 || len(j.Alternatives) > 15 ||
			(j.Source != "" && (!model.ID.MatchString(j.Source) || j.SourceVersion < 1)) || (j.Source == "" && j.SourceVersion != 0) {
			return result, nil, invalid
		}
		seen[j.Spec.ID] = true
		targets[j.Spec.Cluster] = true
		for _, c := range j.Alternatives {
			if !model.ID.MatchString(c.Cluster) || !label.MatchString(c.SKU) {
				return result, nil, invalid
			}
			targets[c.Cluster] = true
		}
	}
	if len(targets) > 16 {
		return result, nil, invalid
	}
	slices.SortFunc(jobs, func(a, b Job) int {
		return cmp.Or(cmp.Compare(b.Priority, a.Priority), cmp.Compare(len(a.Alternatives), len(b.Alternatives)), cmp.Compare(b.Spec.Parallel, a.Spec.Parallel), cmp.Compare(a.Spec.ID, b.Spec.ID))
	})
	sites := map[string]siteState{}
	resolved := make([]placementInput, 0, len(jobs))
	for _, j := range jobs {
		artifact, err := deploymentArtifact(tx, d, j.Spec)
		if err != nil {
			return result, nil, err
		}
		input := placementInput{job: j, artifact: artifact}
		if j.Source != "" {
			source, err := releaseSite(tx, d, j.Source, now)
			if err != nil {
				return result, nil, err
			}
			prior := source.find(j.Source)
			if prior == nil || prior.Version != j.SourceVersion || prior.Spec.Stage != j.Spec.Stage || prior.Artifact != artifact || prior.Spec.Replicas != j.Spec.Replicas || prior.Frozen || !prior.Healthy() || source.Pending[j.Source].RequestID != "" {
				return result, nil, model.Fail(409, "source-unavailable")
			}
			input.sourceGeneration = prior.Generation
			if j.Compact {
				want := prior.Spec
				want.ID = j.Spec.ID
				if want != j.Spec || len(prior.Observed.PodHosts) == 0 || prior.Reserved != want.Replicas*want.Parallel {
					return result, nil, model.Fail(409, "source-unavailable")
				}
				input.excluded = prior.Observed.PodHosts
			}
		}
		choices := map[Choice]bool{}
		for _, c := range append([]Choice{{j.Spec.Cluster, j.Spec.SKU}}, j.Alternatives...) {
			if choices[c] {
				continue
			}
			choices[c] = true
			if _, ok := sites[c.Cluster]; !ok {
				site, err := loadSite(tx, d, c.Cluster, now)
				if err != nil {
					var fault *model.Fault
					if errors.Is(err, store.Missing) || errors.As(err, &fault) && (fault.Code == "heartbeat-required" || fault.Code == "device-conflict") {
						continue
					}
					return result, nil, err
				}
				sites[c.Cluster] = site
			}
			input.choices = append(input.choices, c)
		}
		resolved = append(resolved, input)
		result.Units += j.Spec.Parallel * j.Spec.Replicas
	}
	limits, err := platform.Limits(tx, d)
	if err != nil {
		return result, nil, err
	}
	var used int64
	if err = optional(tx, "used-gpus/"+d, &used); err != nil {
		return result, nil, err
	}
	if limits.GPUs > 0 && limits.GPUs-used < result.Units {
		return result, nil, model.Fail(409, "gpu-quota")
	}
	search := batchSearch{sites: sites, now: now, budget: 512}
	if !search.place(ctx, resolved) {
		if err := ctx.Err(); err != nil {
			return result, nil, err
		}
		return result, nil, model.Fail(409, "no-placement")
	}
	result.Placements = search.plan
	result.Digest = model.Hash([]any{jobs, result.Placements})
	return result, sites, nil
}

type placementInput struct {
	job              Job
	artifact         Artifact
	sourceGeneration int64
	choices          []Choice
	excluded         map[string]int64
}

type batchSearch struct {
	sites  map[string]siteState
	now    int64
	budget int
	plan   []Placement
}

func (s *batchSearch) place(ctx context.Context, jobs []placementInput) bool {
	if len(jobs) == 0 {
		return true
	}
	input := jobs[0]
	type candidate struct {
		p    Placement
		next siteState
	}
	options := []candidate{}
	for _, c := range input.choices {
		if s.budget == 0 || ctx.Err() != nil {
			return false
		}
		s.budget--
		st := s.sites[c.Cluster]
		spec := input.job.Spec
		spec.Cluster, spec.SKU, spec.Pack = c.Cluster, c.SKU, true
		next, err := st.place(spec, input.artifact, input.job.Source, input.sourceGeneration, s.now, input.excluded)
		if err != nil {
			continue
		}
		before, _ := st.pack(spec.Key())
		after, _ := next.pack(spec.Key())
		if len(before) == 0 || len(after) == 0 {
			continue
		}
		p := Placement{Spec: spec, Source: input.job.Source, SourceGeneration: input.sourceGeneration, Hosts: next.find(spec.ID).Hosts, DeviceHash: next.DeviceHash, ClusterGeneration: next.Generation, LargestBefore: slices.Max(before), LargestAfter: slices.Max(after)}
		for _, n := range after {
			if n > 0 && n < spec.Parallel/spec.Nodes() {
				p.Fragments += n
			}
		}
		if input.job.Compact {
			p.LargestAfterRelease = next.withoutSource(p.Source, spec.Key())
			if p.LargestAfterRelease <= p.LargestBefore {
				continue
			}
		}
		options = append(options, candidate{p, next})
	}
	slices.SortFunc(options, func(a, b candidate) int { return comparePlacement(a.p, b.p) })
	// A preferred choice can strand a later model with only one valid SKU.
	// Backtrack before rejecting the full batch, bounding work per transaction.
	for _, o := range options {
		id := o.p.Spec.Cluster
		prior := s.sites[id]
		s.sites[id] = o.next
		s.plan = append(s.plan, o.p)
		if s.place(ctx, jobs[1:]) {
			return true
		}
		s.plan = s.plan[:len(s.plan)-1]
		s.sites[id] = prior
	}
	return false
}

// Estimate the post-drain space using an isolated copy. No early credit is
// applied to the actual reservation, pending workload or project quota.
func (s siteState) withoutSource(id, key string) int64 {
	s.Hardware = slices.Clone(s.Hardware)
	s.Releases = slices.Clone(s.Releases)
	r := s.find(id)
	if r == nil || r.Spec.Key() != key {
		return 0
	}
	s.hardware(key).Reserved -= r.Reserved
	r.Reserved = 0
	r.Observed = Readback{}
	bins, ok := s.pack(key)
	if !ok || len(bins) == 0 {
		return 0
	}
	return slices.Max(bins)
}

func comparePlacement(a, b Placement) int {
	return cmp.Or(cmp.Compare(a.Fragments, b.Fragments), cmp.Compare(a.LargestBefore-a.LargestAfter, b.LargestBefore-b.LargestAfter), cmp.Compare(len(a.Hosts), len(b.Hosts)), cmp.Compare(a.Spec.Cluster, b.Spec.Cluster), cmp.Compare(a.Spec.SKU, b.Spec.SKU))
}

func releaseSite(tx *store.Tx, d, id string, now int64) (Snapshot, error) {
	var cluster string
	if err := tx.Read("compute/id/"+d+id, &cluster); err != nil {
		return Snapshot{}, err
	}
	return snapshot(tx, d, cluster, now)
}

func confirmDestination(tx *store.Tx, d string, r *Release, q Mutation, now int64) error {
	if !model.ID.MatchString(q.Peer) || q.PeerVersion <= 0 || q.Criteria != nil {
		return model.Fail(400, "invalid-action")
	}
	site, err := releaseSite(tx, d, q.Peer, now)
	if err != nil {
		return err
	}
	target := site.find(q.Peer)
	if target == nil || target.Version != q.PeerVersion || target.Source != r.Spec.ID || target.SourceGeneration != r.Generation || target.Artifact != r.Artifact || target.Spec.Stage != r.Spec.Stage || target.Spec.Replicas < r.Spec.Replicas ||
		target.State != "READY" || target.Weight != 100 || !site.routable(target) || site.At < max(target.Changed, target.HealthySince)+30 || site.Pending[q.Peer].RequestID != "" || r.Frozen {
		return model.Fail(409, "destination-unavailable")
	}
	return unallocated(tx, target.Pool)
}
