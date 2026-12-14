package lab

import (
	"context"
	"fmt"

	"infershift/internal/compute"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
)

func computeActor(a fleet.Actor) control.Identity {
	return control.Identity{Tenant: "team", Scope: "chat-prod", Subject: a.Subject, Role: a.Role}
}

func inventory(ctx context.Context, s *control.Service, c fleet.Cluster, at int64) error {
	actor := computeActor(source)
	plan, err := compute.Work(ctx, s, actor, c.ID)
	if err != nil {
		return err
	}
	h := compute.Header{RequestID: model.NewID(), Version: plan.Generation}
	v := compute.Inventory{Header: h, Cluster: c.ID, UID: plan.UID, At: at, Nodes: []compute.Node{}, Readbacks: []compute.Readback{}}
	m := c.Latest()
	for n := int64(0); n < m.GPUs/8; n++ {
		name := fmt.Sprintf("%s-gpu-%03d", c.ID, n+1)
		node := compute.Node{UID: name, DevicesAt: at, Name: name, Zone: fmt.Sprintf("%s-%d", c.Region, n%3+1), Ready: true, GPUs: 8}
		for i := range 8 {
			uuid := fmt.Sprintf("GPU-%s-%d", name, i)
			d := compute.Device{UUID: uuid, SKU: "H100", NUMA: fmt.Sprint(i / 4), MemoryMiB: 81920, UsedMiB: m.KV * 81920 / 100, Util: m.Util, Healthy: true, NVLink: []string{}}
			for peer := range 8 {
				if peer != i {
					d.NVLink = append(d.NVLink, fmt.Sprintf("GPU-%s-%d", name, peer))
				}
			}
			node.Devices = append(node.Devices, d)
			if n == 0 && i == 7 {
				d.Parent = uuid
				d.UUID = "MIG-" + uuid
				d.MIG = "1g.10gb"
				d.MemoryMiB /= 8
				d.UsedMiB /= 8
				d.NVLink = []string{}
				node.Devices = append(node.Devices, d)
			}
		}
		v.Nodes = append(v.Nodes, node)
	}
	for _, i := range plan.Intents {
		r := i.Spec.Replicas
		v.Readbacks = append(v.Readbacks, compute.Readback{ID: i.Spec.ID, Generation: i.Generation, Digest: i.Digest(), Ready: r, Actual: r, Warm: r > 0, Measured: true})
		if i.Cancel {
			v.Readbacks[len(v.Readbacks)-1].Cleanup = "STOPPED"
		}
	}
	_, err = compute.Observe(ctx, s, actor, v)
	return err
}

func SeedCompute(ctx context.Context, s *control.Service) error {
	a := computeActor(admin)
	newHeader := func() compute.Header { return compute.Header{RequestID: model.NewID()} }
	for idx, name := range []string{"vllm", "sglang"} {
		version := fmt.Sprintf("v%d", idx+1)
		image := "lab.invalid/chat@" + model.Hash(version)
		v := compute.Artifact{Model: "chat", Version: version, Engine: name, Image: image}
		if _, err := compute.Publish(ctx, s, a, compute.Publication{Header: newHeader(), Artifact: v}); err != nil {
			return err
		}
	}
	clusters, err := s.Fleet().List(ctx, admin.Domain)
	if err != nil {
		return err
	}
	for _, c := range clusters {
		if c.Source != source.Subject {
			continue
		}
		p := compute.Permit{Header: newHeader(), Config: c.Config, Rules: c.Rules, UID: "kube-" + c.ID}
		if _, err := compute.Authorize(ctx, s, a, p); err != nil {
			return err
		}
		ts := s.Now().Unix()
		if err := inventory(ctx, s, c, ts-1); err != nil {
			return err
		}
		stages := []string{"unified"}
		if c.ID == "shanghai-01" {
			stages = append(stages, "prefill", "decode")
		}
		ids := []string{}
		for _, stage := range stages {
			id := stage + "-" + c.ID
			if stage == "unified" {
				id = "chat-" + c.ID
			}
			spec := compute.Spec{ID: id, Model: "chat", Cluster: c.ID, Version: "v1", Stage: stage, SKU: "H100", Parallel: 4, Replicas: 4}
			if _, err := compute.Deploy(ctx, s, a, compute.Deployment{Header: newHeader(), Spec: spec, ClusterGeneration: c.Generation}); err != nil {
				return err
			}
			ids = append(ids, id)
		}
		if err := inventory(ctx, s, c, ts); err != nil {
			return err
		}
		for _, id := range ids {
			h := newHeader()
			h.Version = 1
			if _, err := compute.Change(ctx, s, a, compute.Mutation{Header: h, ID: id, Action: "PROMOTE"}); err != nil {
				return err
			}
		}
	}
	return nil
}

func TickCompute(ctx context.Context, s *control.Service) error {
	clusters, err := s.Fleet().List(ctx, admin.Domain)
	if err != nil {
		return err
	}
	at := s.Now().Unix()
	for _, c := range clusters {
		if c.Source != source.Subject || c.State == "RETIRED" {
			continue
		}
		for _, site := range sites {
			if site.id == c.ID {
				if err := inventory(ctx, s, c, at); err != nil {
					return err
				}
				break
			}
		}
	}
	return nil
}
