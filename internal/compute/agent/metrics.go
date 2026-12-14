package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"infershift/internal/compute"
	"infershift/internal/fleet"
)

type series struct {
	Metric map[string]string
	Value  []json.RawMessage
}
type vector struct {
	Status          string
	Warnings, Infos []string
	Data            struct {
		ResultType string
		Result     []series
	}
}
type fields map[string]int64
type card struct {
	node, product, numa, links string
	values                     fields
}

var incomplete = errors.New("incomplete or conflicting site measurements")

func (m fields) add(row series, at int64) error {
	key := row.Metric["field"]
	if _, ok := m[key]; ok || key == "" || len(row.Value) != 2 {
		return incomplete
	}
	var raw string
	var stamp float64
	if json.Unmarshal(row.Value[0], &stamp) != nil || stamp > float64(at) || stamp <= float64(at-compute.Freshness) || json.Unmarshal(row.Value[1], &raw) != nil {
		return incomplete
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 || n > 1<<53-1 {
		return incomplete
	}
	m[key] = n
	return nil
}

func (m fields) complete(at int64, fields ...string) bool {
	if len(m) != len(fields)+1 || m["sample_unixtime"] <= 0 || m["sample_unixtime"] > at || at-m["sample_unixtime"] >= compute.Freshness {
		return false
	}
	for _, key := range fields {
		if _, ok := m[key]; !ok {
			return false
		}
	}
	return m["util_percent"] <= 100 && m["healthy"] <= 1
}

func collect(ctx context.Context, ep endpoint, cluster, pool string, at int64, nodes []compute.Node) (fleet.Sample, error) {
	var zero fleet.Sample
	byID := map[string]int{}
	var total int64
	for i, n := range nodes {
		nodes[i].Devices = []compute.Device{}
		nodes[i].DevicesAt = 0
		byID[n.UID] = i
		total += n.GPUs
	}
	params := url.Values{"query": {fmt.Sprintf(`infershift_site_v1{cluster=%q,inference_pool=%q}`, cluster, pool)}, "time": {strconv.FormatInt(at, 10)}, "timeout": {"4s"}}
	var reply vector
	if err := ep.get(ctx, "/api/v1/query?"+params.Encode(), &reply); err != nil {
		return zero, err
	}
	if reply.Status != "success" || len(reply.Warnings)+len(reply.Infos) > 0 || reply.Data.ResultType != "vector" || len(reply.Data.Result) > 10+6*int(total) {
		return zero, incomplete
	}
	site := fields{}
	cards := map[string]card{}
	for _, row := range reply.Data.Result {
		l := row.Metric
		if l["__name__"] != "infershift_site_v1" || l["cluster"] != cluster || l["inference_pool"] != pool {
			return zero, incomplete
		}
		uid, id := l["node_uid"], l["device_uuid"]
		if id == "" && uid == "" {
			if err := site.add(row, at); err != nil {
				return zero, err
			}
			continue
		}
		idx, ok := byID[uid]
		if !ok || id == "" || l["sku"] == "" || l["sku"] != nodes[idx].Product {
			return zero, incomplete
		}
		gpu, ok := cards[id]
		if !ok {
			gpu = card{uid, l["sku"], l["numa"], l["nvlink"], fields{}}
			cards[id] = gpu
		}
		if gpu.node != uid || gpu.product != l["sku"] || gpu.numa != l["numa"] || gpu.links != l["nvlink"] {
			return zero, incomplete
		}
		if err := gpu.values.add(row, at); err != nil {
			return zero, err
		}
	}
	if !site.complete(at, "gpu_count", "util_percent", "kv_percent", "rps", "ttft_ms", "tpot_ms", "active", "healthy", "drained") || site["gpu_count"] != total || int64(len(cards)) != total || site["kv_percent"] > 100 || site["drained"] > 1 || site["ttft_ms"] == 0 || site["tpot_ms"] == 0 {
		return zero, incomplete
	}
	updated := slices.Clone(nodes)
	for id, gpu := range cards {
		m := gpu.values
		if !m.complete(at, "memory_mib", "used_mib", "util_percent", "healthy", "whole") || m["memory_mib"] == 0 || m["used_mib"] > m["memory_mib"] || m["whole"] > 1 {
			return zero, incomplete
		}
		n := &updated[byID[gpu.node]]
		if n.DevicesAt == 0 || n.DevicesAt > m["sample_unixtime"] {
			n.DevicesAt = m["sample_unixtime"]
		}
		peers := []string{}
		if gpu.links != "" {
			peers = strings.Split(gpu.links, ",")
		}
		n.Devices = append(n.Devices, compute.Device{UUID: id, SKU: gpu.product, NUMA: gpu.numa, NVLink: peers, Util: m["util_percent"], UsedMiB: m["used_mib"], MemoryMiB: m["memory_mib"], Healthy: m["healthy"] == 1 && m["whole"] == 1})
	}
	for _, n := range updated {
		if int64(len(n.Devices)) != n.GPUs {
			return zero, incomplete
		}
		slices.SortFunc(n.Devices, func(a, b compute.Device) int { return strings.Compare(a.UUID, b.UUID) })
	}
	copy(nodes, updated)
	return fleet.Sample{At: site["sample_unixtime"], GPUs: total, Util: site["util_percent"], KV: site["kv_percent"], RPS: site["rps"], TTFT: site["ttft_ms"], TPOT: site["tpot_ms"], Active: site["active"], Healthy: site["healthy"] == 1, Drained: site["drained"] == 1, Peers: []string{}, Latency: "MEASURED"}, nil
}
