package agent

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"infershift/internal/compute"
	"infershift/internal/compute/engine"
	"infershift/internal/model"
)

type object map[string]any

const (
	owner      = "infershift.io/release"
	generation = "infershift.io/generation"
	digest     = "infershift.io/digest"
	cleanup    = "infershift.io/cleanup"
)

type deployment struct {
	Metadata meta
	Spec     struct {
		ServiceName, PodManagementPolicy string
		Replicas                         *int64
		Template                         struct {
			Metadata meta
			Spec     struct {
				Affinity       object
				InitContainers []verifier
				NodeSelector   map[string]string
				Containers     []struct {
					Name, Image   string
					Env           []struct{ Name, Value string }
					Args, Command []string
					Resources     struct{ Limits map[string]string }
				}
			}
		}
	}
	Status struct{ ObservedGeneration, Replicas, ReadyReplicas, UpdatedReplicas, AvailableReplicas int64 }
}

func labels(i compute.Intent) map[string]string { return map[string]string{owner: i.Spec.ID} }
func version(i compute.Intent) map[string]string {
	return map[string]string{generation: strconv.FormatInt(i.Generation, 10), digest: i.Digest()}
}
func nodeSelector(i compute.Intent) map[string]string {
	selectors := map[string]string{"infershift.io/pool": i.Pool, "nvidia.com/gpu.product": i.Spec.SKU}
	if i.Spec.Zone != "" {
		selectors["topology.kubernetes.io/zone"] = i.Spec.Zone
	}
	return selectors
}

func manifest(i compute.Intent, l engine.Process) object {
	vars := []object{}
	for _, k := range slices.Sorted(maps.Keys(l.Env)) {
		vars = append(vars, object{"name": k, "value": l.Env[k]})
	}
	container := object{
		"name": "inference", "image": i.Artifact.Image, "env": vars,
		"ports":           []object{{"name": "http", "containerPort": 8000}},
		"resources":       object{"limits": object{i.Spec.Resource(): strconv.FormatInt(i.Spec.Parallel/i.Spec.Nodes(), 10)}},
		"readinessProbe":  object{"httpGet": object{"path": "/health", "port": 8000}, "periodSeconds": 5},
		"securityContext": object{"allowPrivilegeEscalation": false, "capabilities": object{"drop": []string{"ALL"}}},
	}
	if len(l.Command) > 0 {
		container["command"] = l.Command
		container["args"] = l.Args
	}
	spec := object{"automountServiceAccountToken": false, "terminationGracePeriodSeconds": 120,
		"securityContext": object{"runAsNonRoot": true, "seccompProfile": object{"type": "RuntimeDefault"}},
		"containers":      []object{container}, "nodeSelector": nodeSelector(i),
		"topologySpreadConstraints": []object{{"maxSkew": 1, "topologyKey": "kubernetes.io/hostname", "whenUnsatisfiable": "ScheduleAnyway", "labelSelector": object{"matchLabels": labels(i)}}},
	}
	if i.Artifact.RuntimeVersion != "" {
		spec["initContainers"] = []object{verifierManifest(i.Artifact)}
	}
	body := object{"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": object{"name": compute.ServiceName(i.Spec.ID), "labels": labels(i), "annotations": version(i)},
		"spec": object{"replicas": i.Spec.Replicas, "selector": object{"matchLabels": labels(i)}, "strategy": object{"type": "Recreate"},
			"template": object{"metadata": object{"labels": labels(i)}, "spec": spec}}}
	if i.Spec.Nodes() > 1 {
		groupManifest(body, i)
	}
	if len(i.Hosts) > 0 {
		affinity, _ := spec["affinity"].(object)
		if affinity == nil {
			affinity = object{}
		}
		terms := make([]object, 0, len(i.Hosts))
		for _, name := range i.Hosts {
			terms = append(terms, object{"matchFields": []object{{"key": "metadata.name", "operator": "In", "values": []string{name}}}})
		}
		affinity["nodeAffinity"] = object{"requiredDuringSchedulingIgnoredDuringExecution": object{"nodeSelectorTerms": terms}}
		spec["affinity"] = affinity
	}
	return body
}

func matchesLimits(i compute.Intent, limits map[string]string) bool {
	for key := range limits {
		if strings.HasPrefix(key, "nvidia.com/") && key != i.Spec.Resource() {
			return false
		}
	}
	return limits[i.Spec.Resource()] == fmt.Sprint(i.Spec.Parallel/i.Spec.Nodes())
}

func (k kube) ensure(ctx context.Context, i compute.Intent) (deployment, error) {
	var d deployment
	p, ok := engine.Lookup(i.Artifact.Engine)
	if !k.apply || !ok || !slices.Contains(k.images, i.Artifact.Image) {
		return d, errors.New("actuation disabled for image")
	}
	if i.Cancel && (i.Spec.Replicas != 0 || i.Generation < 2) {
		return d, errors.New("invalid cleanup intent")
	}
	path := "/apis/apps/v1/namespaces/" + k.namespace + "/deployments"
	nodes := i.Spec.Nodes()
	replicas := nodes * i.Spec.Replicas
	if nodes > 1 {
		path = "/apis/apps/v1/namespaces/" + k.namespace + "/statefulsets"
		if i.Spec.Replicas > 0 && k.plan.Pending[i.Spec.ID].RequestID == "" {
			if err := k.service(ctx, i, true); err != nil {
				return d, err
			}
		}
	}
	item := path + "/" + compute.ServiceName(i.Spec.ID)
	l := launch(i, p)
	err := k.get(ctx, item, &d)
	if q, ok := k.plan.Pending[i.Spec.ID]; ok {
		if err != nil {
			return d, err
		}
		if err = k.fence(ctx, item, d, q); err != nil {
			return d, err
		}
		return d, errors.New("prior growth resolved; reload assignment")
	}
	if errors.Is(err, missing) {
		if i.Cancel {
			// A bare 404 races delayed creates. Claim the same name with a durable zero-replica generation.
			fence := manifest(i, l)
			fence["metadata"].(object)["annotations"].(map[string]string)[cleanup] = "ABSENT"
			if err = k.call(ctx, "POST", path, fence, nil, compute.Header{}); err != nil {
				return d, err
			}
			err = k.get(ctx, item, &d)
			return d, err
		}
		if time.Now().Unix() >= k.expansionUntil {
			return d, errors.New("device evidence required for deployment")
		}
		if i.Generation != 1 {
			return d, errors.New("missing deployment fence")
		}
		initial := i
		initial.Spec.Replicas = 0
		initial.Generation = 0
		err = k.call(ctx, "POST", path, manifest(initial, l), &d, compute.Header{})
	}
	if err != nil {
		return d, err
	}
	m := d.Metadata
	seq, err := strconv.ParseInt(m.Annotations[generation], 10, 64)
	if err != nil || d.Spec.Replicas == nil || *d.Spec.Replicas < 0 || *d.Spec.Replicas > compute.MaxReplicas || seq < 0 || seq == 0 && *d.Spec.Replicas != 0 || seq > i.Generation || m.Labels[owner] != i.Spec.ID || m.DeletionTimestamp != "" || !model.Digest.MatchString(m.Annotations[digest]) {
		return d, errors.New("invalid deployment ownership or generation")
	}
	prior := i
	prior.Generation = seq
	prior.Cancel = i.Cancel && seq == i.Generation
	if nodes > 1 && (d.Spec.ServiceName != compute.ServiceName(i.Spec.ID)+"-peers" || d.Spec.PodManagementPolicy != "Parallel" || *d.Spec.Replicas%nodes != 0) {
		return d, errors.New("group configuration drift")
	}
	prior.Spec.Replicas = *d.Spec.Replicas / nodes
	if prior.Digest() != m.Annotations[digest] || seq == i.Generation && *d.Spec.Replicas != replicas {
		return d, errors.New("conflicting deployment")
	}
	t := d.Spec.Template
	if i.Spec.Constrained() || nodes > 1 {
		expected := manifest(i, l)["spec"].(object)["template"].(object)["spec"].(object)["affinity"]
		if i.Spec.Constrained() && len(i.Hosts) == 0 || model.Hash(t.Spec.Affinity) != model.Hash(expected) {
			return d, errors.New("node affinity drift")
		}
	}
	if !validVerifier(t.Spec.InitContainers, i.Artifact) || t.Metadata.Labels[owner] != i.Spec.ID || len(t.Spec.Containers) != 1 || !maps.Equal(t.Spec.NodeSelector, nodeSelector(i)) {
		return d, errors.New("pod template drift")
	}
	c := t.Spec.Containers[0]
	if c.Name != "inference" || c.Image != i.Artifact.Image || !slices.Equal(c.Command, l.Command) || !slices.Equal(c.Args, l.Args) || !matchesLimits(i, c.Resources.Limits) {
		return d, errors.New("container drift")
	}
	env := map[string]string{}
	for _, e := range c.Env {
		env[e.Name] = e.Value
	}
	if len(c.Env) != len(l.Env) || !maps.Equal(env, l.Env) {
		return d, errors.New("environment drift")
	}
	if seq == i.Generation {
		return d, nil
	}
	if m.ResourceVersion == "" || !i.Cancel && i.Generation != seq+1 {
		return d, errors.New("deployment generation gap")
	}
	if replicas > *d.Spec.Replicas && time.Now().Unix() >= k.expansionUntil {
		return d, errors.New("device evidence required for expansion")
	}
	annotations := version(i)
	if i.Cancel {
		annotations[cleanup] = "STOPPED"
	}
	patch := object{"metadata": object{"resourceVersion": m.ResourceVersion, "annotations": annotations}, "spec": object{"replicas": replicas}}
	if replicas > *d.Spec.Replicas {
		return k.grow(ctx, i, m, item, patch)
	}
	var updated deployment
	err = k.call(ctx, "PATCH", item, patch, &updated, compute.Header{})
	if err == nil && i.Cancel {
		updated = deployment{}
		err = k.get(ctx, item, &updated)
	}
	return updated, err
}
