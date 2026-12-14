package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"infershift/internal/compute"
	"infershift/internal/compute/engine"
	"infershift/internal/fleet"
	"infershift/internal/model"
)

type Agent struct {
	progress, success atomic.Int64
	cluster           string
	control           endpoint
	k                 kube
}

func probe(ctx context.Context, ep endpoint, i compute.Intent) (int64, int64, error) {
	p, ok := engine.Lookup(i.Artifact.Engine)
	if !ok {
		return 0, 0, errors.New("unknown engine")
	}
	var resp struct {
		Model   string
		Choices []struct{ Text string }
		Usage   struct {
			Completion int64 `json:"completion_tokens"`
		}
	}
	body := object{"model": i.Spec.Model, "prompt": "Warmup", "max_tokens": 1, "temperature": 0}
	if err := ep.call(ctx, "POST", "/v1/completions", body, &resp, compute.Header{}); err != nil {
		return 0, 0, err
	}
	if len(resp.Choices) != 1 || resp.Usage.Completion != 1 || resp.Model != i.Spec.Model {
		return 0, 0, errors.New("unverified model warmup")
	}
	var metrics string
	if err := ep.get(ctx, "/metrics", &metrics); err != nil {
		return 0, 0, err
	}
	queue, active, ok := p.Load(metrics)
	if !ok {
		return 0, 0, errors.New("missing load metrics")
	}
	return queue, active, nil
}

func probeRuntime(ctx context.Context, ep endpoint, i compute.Intent, site *engine.Site) (int64, int64, error) {
	return probeRank(ctx, ep, i, site, 0)
}

func probeRank(ctx context.Context, ep endpoint, i compute.Intent, site *engine.Site, rank int64) (int64, int64, error) {
	if site != nil {
		runtime, ok := compute.ResolveRuntime(site, i.Artifact, i.Spec)
		if !ok {
			return 0, 0, errors.New("unsupported runtime")
		}
		if runtime.Version != "" {
			var body string
			if err := ep.get(ctx, "/infershift/v1/runtime", &body); err != nil {
				return 0, 0, err
			}
			var got engine.RuntimeReport
			want := engine.RuntimeReport{WeightsDigest: i.Artifact.WeightsDigest, TokenizerDigest: i.Artifact.TokenizerDigest, Nodes: i.Spec.NodesPerReplica, Rank: rank, Engine: runtime.Engine, Version: runtime.Version, Image: runtime.Image, Model: i.Spec.Model, ModelVersion: i.Spec.Version, Stage: i.Spec.Stage, Handoff: runtime.Handoff}
			if len(body) > 4096 || model.Decode([]byte(body), &got) != nil || got != want {
				return 0, 0, errors.New("runtime mismatch")
			}
		}
	}
	if rank > 0 {
		return 0, 0, nil
	}
	return probe(ctx, ep, i)
}

type pod struct {
	Spec struct {
		NodeName       string
		InitContainers []verifier
		Containers     []struct {
			Image     string
			Resources struct{ Limits map[string]string }
		}
	}
	Metadata meta
	Status   struct {
		PodIP                 string
		Conditions            []condition
		InitContainerStatuses []verification
		ContainerStatuses     []struct {
			Image, ImageID string
			Ready          bool
		}
	}
}

func (k kube) readback(ctx context.Context, i compute.Intent) compute.Readback {
	b := compute.Readback{ID: i.Spec.ID, Generation: i.Generation, Digest: i.Digest(), Issue: "actuation-disabled"}
	if !k.apply {
		return b
	}
	runtime, supported := compute.ResolveRuntime(k.site, i.Artifact, i.Spec)
	if !supported && i.Spec.Replicas > 0 && k.plan.Pending[i.Spec.ID].RequestID == "" {
		b.Issue = "site-capability-required"
		return b
	}
	b.Issue = "deployment-unconfirmed"
	d, err := k.ensure(ctx, i)
	if err != nil {
		slog.Warn("deployment held", "id", i.Spec.ID, "error", err)
		return b
	}
	m, s := d.Metadata, d.Status
	nodes := i.Spec.Nodes()
	if m.Generation < 1 || s.ObservedGeneration != m.Generation || m.Annotations[digest] != b.Digest || m.Labels[owner] != i.Spec.ID || m.DeletionTimestamp != "" || m.Annotations[generation] != strconv.FormatInt(i.Generation, 10) || d.Spec.Replicas == nil || *d.Spec.Replicas != i.Spec.Replicas*nodes {
		return b
	}
	b.Issue = "service-unconfirmed"
	if i.Spec.Replicas > 0 {
		if err = k.service(ctx, i, false); err != nil {
			return b
		}
	}
	b.Issue = "pods-unconfirmed"
	var list struct {
		Metadata struct{ Continue string }
		Items    []pod
	}
	path := k.core() + "/pods?limit=512&labelSelector=" + url.QueryEscape(owner+"="+i.Spec.ID)
	if err = k.get(ctx, path, &list); err != nil || list.Items == nil || list.Metadata.Continue != "" {
		return b
	}
	if nodes > 1 && int64(len(list.Items)) != i.Spec.Replicas*nodes {
		return b
	}
	b.Actual = int64(len(list.Items))
	if b.Actual > 2*compute.MaxReplicas {
		b.Actual = 0
		return b
	}
	if s.Replicas != b.Actual || s.ReadyReplicas > b.Actual {
		return b
	}
	b.Ready = s.ReadyReplicas
	if b.Actual != i.Spec.Replicas*nodes || b.Ready != b.Actual || s.UpdatedReplicas != b.Actual || s.AvailableReplicas != b.Actual {
		return b
	}
	b.Issue = "warmup-unconfirmed"
	targets := make([]endpoint, len(list.Items))
	hosts := map[string]bool{}
	podHosts := map[string]int64{}
	seen := map[string]bool{}
	for idx, pod := range list.Items {
		podHosts[pod.Spec.NodeName]++
		if len(pod.Spec.Containers) != 1 || !matchesLimits(i, pod.Spec.Containers[0].Resources.Limits) || (i.Spec.Constrained() && !slices.Contains(i.Hosts, pod.Spec.NodeName)) {
			b.Issue = "placement-unconfirmed"
			return b
		}
		if nodes > 1 {
			rank, err := strconv.Atoi(strings.TrimPrefix(pod.Metadata.Name, compute.ServiceName(i.Spec.ID)+"-"))
			host := pod.Spec.NodeName
			refs := pod.Metadata.OwnerReferences
			if err != nil || rank < 0 || rank >= len(targets) || pod.Metadata.Name != compute.ServiceName(i.Spec.ID)+"-"+strconv.Itoa(rank) || targets[rank].client != nil || host == "" || hosts[host] || len(refs) != 1 || !refs[0].Controller || m.UID == "" || refs[0].UID != m.UID {
				return b
			}
			idx = rank
			hosts[host] = true
		}
		ip, err := netip.ParseAddr(pod.Status.PodIP)
		if err != nil || seen[pod.Status.PodIP] || !ip.IsGlobalUnicast() || pod.Metadata.DeletionTimestamp != "" || !ready(pod.Status.Conditions) || pod.Metadata.Labels[owner] != i.Spec.ID {
			return b
		}
		seen[pod.Status.PodIP] = true
		status := pod.Status.ContainerStatuses
		if len(status) != 1 || !status[0].Ready || !verified(pod, i.Artifact) {
			return b
		}
		allowed := false
		for _, cidr := range k.networks {
			if cidr.Contains(ip) {
				allowed = true
				break
			}
		}
		if !allowed {
			return b
		}
		ep := endpoint{base: "http://" + netip.AddrPortFrom(ip, 8000).String(), client: k.pods}
		targets[idx] = ep
	}
	if !measurePods(ctx, targets, i, k.site, &b) {
		return b
	}
	if i.Cancel {
		b.Cleanup = m.Annotations[cleanup]
		if b.Actual != 0 || m.ResourceVersion == "" || (b.Cleanup != "ABSENT" && b.Cleanup != "STOPPED") {
			return b
		}
	}
	if k.site != nil && b.Ready > 0 {
		b.WeightsDigest = runtime.WeightsDigest
		b.TokenizerDigest = runtime.TokenizerDigest
		if nodes > 1 {
			b.VerifiedRanks = b.Ready
			b.Actual /= nodes
			b.Ready /= nodes
		}
		b.RuntimeVersion = runtime.Version
	}
	if len(podHosts) > 0 && podHosts[""] == 0 {
		b.PodHosts = podHosts
	}
	b.Issue = ""
	b.Warm = b.Ready > 0
	b.Measured = true
	return b
}

func parallel(ctx context.Context, n int, fn func(int)) {
	var next atomic.Int64
	var jobs sync.WaitGroup
	for range min(4, n) {
		jobs.Go(func() {
			for ctx.Err() == nil {
				idx := int(next.Add(1)) - 1
				if idx >= n {
					return
				}
				fn(idx)
			}
		})
	}
	jobs.Wait()
}

func measurePods(ctx context.Context, targets []endpoint, i compute.Intent, site *engine.Site, b *compute.Readback) bool {
	cycle, cancel := context.WithCancel(ctx)
	defer cancel()
	type load struct{ queue, active int64 }
	samples := make([]load, len(targets))
	parallel(cycle, len(targets), func(j int) {
		rank := int64(0)
		if i.Spec.Nodes() > 1 {
			rank = int64(j)
		}
		queue, active, err := probeRank(cycle, targets[j], i, site, rank)
		if err != nil {
			cancel()
			return
		}
		samples[j] = load{queue, active}
	})
	if cycle.Err() != nil {
		return false
	}
	for _, sample := range samples {
		if sample.queue > 1e9-b.Queue || sample.active > 1e9-b.Active {
			b.Queue = 0
			b.Active = 0
			return false
		}
		b.Queue += sample.queue
		b.Active += sample.active
	}
	return true
}

func (k kube) readbacks(ctx context.Context, intents []compute.Intent) []compute.Readback {
	out := make([]compute.Readback, len(intents))
	if len(intents) == 0 {
		return out
	}
	budget := 18 * time.Second
	if end, ok := ctx.Deadline(); ok {
		remaining := time.Until(end)
		budget = min(budget, remaining-min(5*time.Second, remaining/4))
	}
	cycle, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	// A queue of slow deployments must leave time for later targets and the inventory POST.
	perTarget := min(6*time.Second, budget/time.Duration((len(intents)+3)/4))
	parallel(cycle, len(intents), func(idx int) {
		step, stop := context.WithTimeout(cycle, perTarget)
		defer stop()
		result := k.readback(step, intents[idx])
		if step.Err() == nil {
			out[idx] = result
		}
	})
	for j, i := range intents {
		if out[j].ID == "" {
			out[j] = compute.Readback{ID: i.Spec.ID, Generation: i.Generation, Digest: i.Digest(), Issue: "probe-deadline"}
		}
	}
	return out
}

func (a *Agent) Sync(ctx context.Context) error {
	var ns struct{ Metadata meta }
	if err := a.k.get(ctx, "/api/v1/namespaces/kube-system", &ns); err != nil {
		return err
	}
	uid := ns.Metadata.UID
	if !model.ID.MatchString(uid) {
		return errors.New("missing Kubernetes UID")
	}
	path := "/v1/compute/agent/" + a.cluster
	var plan compute.Assignment
	if err := a.control.get(ctx, path, &plan); errors.Is(err, missing) {
		q := compute.Enrollment{Header: compute.Header{RequestID: model.NewID()}, Cluster: a.cluster, UID: uid}
		if err = a.control.call(ctx, "POST", "/v1/compute/enroll", q, nil, q.Header); err != nil {
			return err
		}
		if err = a.control.get(ctx, path, &plan); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if plan.UID != uid || plan.Generation < 1 || !model.ID.MatchString(plan.Pool) || len(plan.Intents) > compute.MaxDeployments {
		return errors.New("unbound cluster")
	}
	ts := time.Now().Unix()
	var nodes []compute.Node
	var sample fleet.Sample
	var telemetryErr error
	if a.k.siteDir != "" {
		var readErr error
		nodes, sample, readErr = a.k.siteInventory(ctx, a.cluster, plan.Pool, ts)
		if readErr != nil {
			return readErr
		}
	} else {
		var readErr error
		nodes, readErr = a.k.nodes(ctx, plan.Pool, ts)
		if readErr != nil {
			return readErr
		}
		if a.k.metrics != nil {
			sample, telemetryErr = collect(ctx, *a.k.metrics, a.cluster, plan.Pool, ts, nodes)
		} else {
			sample, telemetryErr = a.k.telemetry(ctx)
		}
	}
	if telemetryErr == nil {
		h := compute.Header{RequestID: model.NewID(), Version: plan.Generation}
		report := fleet.Report{RequestID: h.RequestID, Version: h.Version, ID: a.cluster, Sample: sample}
		telemetryErr = a.control.call(ctx, "POST", "/v1/telemetry", report, nil, h)
	}
	if a.k.apply && telemetryErr == nil && len(plan.Intents) > 0 {
		var latest compute.Assignment
		if err := a.control.get(ctx, path, &latest); err != nil {
			return err
		}
		if latest.Generation != plan.Generation || latest.UID != uid || latest.Pool != plan.Pool || len(latest.Intents) > compute.MaxDeployments {
			return errors.New("cluster changed during collection")
		}
		plan = latest
	}
	k := a.k
	k.control = a.control
	k.plan = plan
	k.apply = k.apply && (plan.State == "ACTIVE" || plan.State == "DRAINING" || plan.State == "MAINTENANCE") && telemetryErr == nil && (sample.Healthy || sample.Drained) && sample.At <= ts && ts-sample.At < compute.Freshness
	for _, i := range plan.Intents {
		if i.Spec.Cluster != a.cluster || i.Pool != plan.Pool {
			return errors.New("wrong deployment scope")
		}
	}
	v := compute.Inventory{Site: k.site, Header: compute.Header{RequestID: model.NewID(), Version: plan.Generation}, Cluster: a.cluster, UID: uid, At: ts, Nodes: nodes}
	k.expansionUntil = compute.ExpansionUntil(v, plan, sample)
	v.Readbacks = k.readbacks(ctx, plan.Intents)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if len(model.Canonical(v)) > 1<<20 {
		return errors.New("inventory exceeds 1 MiB")
	}
	if err := a.control.call(ctx, "POST", "/v1/compute/inventory", v, nil, v.Header); err != nil {
		return err
	}
	if telemetryErr != nil {
		return fmt.Errorf("telemetry unavailable: %w", telemetryErr)
	}
	return nil
}

func (a *Agent) Run(ctx context.Context) {
	for ctx.Err() == nil {
		cycle, cancel := context.WithTimeout(ctx, 25*time.Second)
		err := a.Sync(cycle)
		cancel()
		now := time.Now().Unix()
		a.progress.Store(now)
		if err == nil {
			a.success.Store(now)
		}
		if err != nil && ctx.Err() == nil {
			slog.Warn("agent cycle incomplete", "cluster", a.cluster, "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}
