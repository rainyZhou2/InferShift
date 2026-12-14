package agent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"

	"infershift/internal/compute"
	"infershift/internal/compute/engine"
	"infershift/internal/fleet"
	"infershift/internal/model"
)

type kube struct {
	siteDir string
	reports map[string]deviceReport
	control endpoint
	plan    compute.Assignment
	site    *engine.Site
	metrics *endpoint
	endpoint
	namespace      string
	apply          bool
	expansionUntil int64
	images         []string
	networks       []netip.Prefix
	pods           *http.Client
}

type meta struct {
	OwnerReferences []struct {
		UID        string
		Controller bool
	}
	Name, UID, ResourceVersion, DeletionTimestamp string
	Generation                                    int64
	Labels, Annotations                           map[string]string
}
type condition struct{ Type, Status string }

func ready(conditions []condition) bool {
	for _, c := range conditions {
		if c.Type == "Ready" {
			return c.Status == "True"
		}
	}
	return false
}

type node struct {
	Metadata meta
	Spec     struct{ Unschedulable bool }
	Status   struct {
		Allocatable map[string]string
		Conditions  []condition
	}
}
type deviceReport struct {
	At      int64
	Devices []compute.Device
}

func (k kube) nodes(ctx context.Context, pool string, at int64) ([]compute.Node, error) {
	out := []compute.Node{}
	params := url.Values{"labelSelector": {"infershift.io/pool=" + pool}, "limit": {"64"}}
	for page := 0; page < 64; page++ {
		var list struct {
			Metadata struct{ Continue string }
			Items    []node
		}
		if err := k.get(ctx, "/api/v1/nodes?"+params.Encode(), &list); err != nil {
			return nil, err
		}
		if list.Items == nil {
			return nil, errors.New("missing node list")
		}
		for _, n := range list.Items {
			m := n.Metadata
			item := compute.Node{Product: m.Labels["nvidia.com/gpu.product"], UID: m.UID, Name: m.Name, Zone: m.Labels["topology.kubernetes.io/zone"], Ready: ready(n.Status.Conditions) && !n.Spec.Unschedulable && m.DeletionTimestamp == "", Devices: []compute.Device{}}
			if count := n.Status.Allocatable["nvidia.com/gpu"]; count != "" {
				value, err := strconv.ParseInt(count, 10, 32)
				if err != nil || value < 0 {
					return nil, errors.New("invalid device count")
				}
				item.GPUs = value
			}
			raw := m.Annotations["infershift.io/devices"]
			if k.metrics == nil && (k.reports != nil || raw != "") {
				report, found := k.reports[m.UID]
				if k.reports != nil && !found || k.reports == nil && model.Decode([]byte(raw), &report) != nil {
					return nil, errors.New("invalid device evidence")
				}
				if report.At <= at && at-report.At < compute.Freshness {
					for j, d := range report.Devices {
						if d.Parent == "" && m.Labels["nvidia.com/gpu.product"] != d.SKU {
							report.Devices[j].Healthy = false
						}
					}
					parents := map[string]bool{}
					for _, d := range report.Devices {
						if d.Parent != "" {
							parents[d.Parent] = true
						}
					}
					if len(parents) > 0 || k.reports != nil {
						for key, count := range n.Status.Allocatable {
							profile, ok := strings.CutPrefix(key, "nvidia.com/mig-")
							if !ok {
								continue
							}
							value, err := strconv.ParseInt(count, 10, 32)
							if err != nil || value < 0 {
								return nil, errors.New("invalid MIG count")
							}
							if value > 0 {
								if item.MIGAllocatable == nil {
									item.MIGAllocatable = map[string]int64{}
								}
								item.MIGAllocatable[profile] = value
							}
						}
						// Mixed mode exports only unsliced cards under nvidia.com/gpu.
						if len(item.MIGAllocatable) > 0 {
							item.GPUs += int64(len(parents))
						}
					}
					item.Devices = report.Devices
					item.DevicesAt = report.At
				}
			}
			out = append(out, item)
		}
		if list.Metadata.Continue == "" {
			return out, nil
		}
		params.Set("continue", list.Metadata.Continue)
	}
	return nil, errors.New("node page budget exceeded")
}

func (k kube) core() string { return "/api/v1/namespaces/" + k.namespace }
func (k kube) telemetry(ctx context.Context) (fleet.Sample, error) {
	var cm struct{ Data map[string]json.RawMessage }
	if err := k.get(ctx, k.core()+"/configmaps/infershift-telemetry", &cm); err != nil {
		return fleet.Sample{}, err
	}
	var raw string
	var m fleet.Sample
	if json.Unmarshal(cm.Data["sample.json"], &raw) != nil || model.Decode([]byte(raw), &m) != nil {
		return m, errors.New("invalid telemetry")
	}
	return m, nil
}
