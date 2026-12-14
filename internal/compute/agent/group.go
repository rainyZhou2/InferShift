package agent

import (
	"context"
	"errors"
	"maps"
	"strconv"
	"time"

	"infershift/internal/compute"
	"infershift/internal/compute/engine"
)

func launch(i compute.Intent, p engine.Profile) engine.Process {
	l := p.Launch(i.Spec.Model, i.Spec.Stage, i.Spec.Parallel)
	if i.Artifact.RuntimeVersion != "" {
		l.Env["INFERSHIFT_ENGINE"] = p.Name
		l.Env["INFERSHIFT_MODEL_VERSION"] = i.Spec.Version
		l.Env["INFERSHIFT_RUNTIME_VERSION"] = i.Artifact.RuntimeVersion
		l.Env["INFERSHIFT_WEIGHTS_DIGEST"] = i.Artifact.WeightsDigest
		l.Env["INFERSHIFT_TOKENIZER_DIGEST"] = i.Artifact.TokenizerDigest
	}
	if n := i.Spec.Nodes(); n > 1 {
		l.Command, l.Args = nil, nil
		l.Env["INFERSHIFT_GROUP_SIZE"] = strconv.FormatInt(n, 10)
		l.Env["INFERSHIFT_LOCAL_PARALLEL"] = strconv.FormatInt(i.Spec.Parallel/n, 10)
		l.Env["INFERSHIFT_COORDINATOR"] = compute.ServiceName(i.Spec.ID) + "-0." + compute.ServiceName(i.Spec.ID) + "-peers:29500"
	}
	return l
}

func groupManifest(body object, i compute.Intent) {
	name := compute.ServiceName(i.Spec.ID)
	body["kind"] = "StatefulSet"
	spec := body["spec"].(object)
	delete(spec, "strategy")
	spec["serviceName"] = name + "-peers"
	spec["podManagementPolicy"] = "Parallel"
	spec["replicas"] = i.Spec.Nodes() * i.Spec.Replicas
	pod := spec["template"].(object)["spec"].(object)
	pod["affinity"] = object{"podAntiAffinity": object{"requiredDuringSchedulingIgnoredDuringExecution": []object{{"topologyKey": "kubernetes.io/hostname", "labelSelector": object{"matchLabels": labels(i)}}}}}
}

func serviceManifest(i compute.Intent, peers bool) object {
	name := compute.ServiceName(i.Spec.ID)
	selector := labels(i)
	spec := object{"type": "ClusterIP", "selector": selector}
	port := 8000
	if peers {
		name += "-peers"
		spec["clusterIP"] = "None"
		spec["publishNotReadyAddresses"] = true
		port = 29500
	} else if i.Spec.Nodes() > 1 {
		selector["statefulset.kubernetes.io/pod-name"] = name + "-0"
	}
	spec["ports"] = []object{{"name": "tcp", "port": port, "targetPort": port}}
	return object{"apiVersion": "v1", "kind": "Service", "metadata": object{"name": name, "labels": labels(i)}, "spec": spec}
}

func (k kube) service(ctx context.Context, i compute.Intent, peers bool) error {
	path := k.core() + "/services"
	body := serviceManifest(i, peers)
	name := body["metadata"].(object)["name"].(string)
	var svc struct {
		Metadata meta
		Spec     struct {
			Selector                 map[string]string
			Type, ClusterIP          string
			PublishNotReadyAddresses bool
			Ports                    []struct{ Port, TargetPort int }
		}
	}
	if err := k.get(ctx, path+"/"+name, &svc); errors.Is(err, missing) {
		if time.Now().Unix() >= k.expansionUntil {
			return errors.New("device evidence required for service creation")
		}
		if err = k.call(ctx, "POST", path, body, &svc, compute.Header{}); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	expected := body["spec"].(object)
	port := expected["ports"].([]object)[0]["port"].(int)
	if svc.Metadata.Labels[owner] != i.Spec.ID || svc.Metadata.DeletionTimestamp != "" || !maps.Equal(svc.Spec.Selector, expected["selector"].(map[string]string)) || svc.Spec.Type != "ClusterIP" || svc.Spec.PublishNotReadyAddresses != peers || (svc.Spec.ClusterIP == "None") != peers || len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0].Port != port || svc.Spec.Ports[0].TargetPort != port {
		return errors.New("service drift")
	}
	return nil
}
