package agent

import (
	"context"
	"errors"
	"io"
	"maps"
	"os"

	"infershift/internal/compute"
	"infershift/internal/fleet"
	"infershift/internal/model"
)

type siteSnapshot struct {
	Cluster, Pool string
	Sample        fleet.Sample
	Nodes         map[string]deviceReport
}

// Read one atomically replaced batch from a read-only mount. Never combine
// a heartbeat from this batch with a device annotation or another batch.
func (k kube) siteInventory(ctx context.Context, cluster, pool string, ts int64) ([]compute.Node, fleet.Sample, error) {
	var batch siteSnapshot
	bad := errors.New("unbound or stale site inventory")
	root, err := os.OpenRoot(k.siteDir)
	if err != nil {
		return nil, fleet.Sample{}, err
	}
	defer root.Close()
	f, err := root.Open("agent.json")
	if err != nil {
		return nil, fleet.Sample{}, err
	}
	defer f.Close()
	const size = 8 << 20
	stat, err := f.Stat()
	if err != nil || !stat.Mode().IsRegular() || stat.Size() > size {
		return nil, fleet.Sample{}, bad
	}
	raw, err := io.ReadAll(io.LimitReader(f, size+1))
	if err != nil || len(raw) > size || model.Decode(raw, &batch) != nil || batch.Cluster != cluster || batch.Pool != pool || batch.Sample.Drained || batch.Sample.At > ts || batch.Sample.At <= ts-compute.Freshness || len(batch.Nodes) == 0 || len(batch.Nodes) > 4096 {
		return nil, fleet.Sample{}, bad
	}
	k.reports = batch.Nodes
	nodes, err := k.nodes(ctx, pool, ts)
	if err != nil {
		return nil, fleet.Sample{}, err
	}
	if len(nodes) != len(batch.Nodes) {
		return nil, fleet.Sample{}, bad
	}
	var count int64
	for _, n := range nodes {
		if _, ok := batch.Nodes[n.UID]; !ok || n.DevicesAt < batch.Sample.At || n.GPUs <= 0 {
			return nil, fleet.Sample{}, bad
		}
		delete(batch.Nodes, n.UID)
		var physical int64
		slices := map[string]int64{}
		for _, d := range n.Devices {
			if d.Parent == "" {
				physical++
			} else {
				slices[d.MIG]++
			}
			if !d.Healthy && batch.Sample.Healthy {
				return nil, fleet.Sample{}, bad
			}
		}
		if physical != n.GPUs || !maps.Equal(slices, n.MIGAllocatable) {
			return nil, fleet.Sample{}, bad
		}
		count += physical
	}
	if count != batch.Sample.GPUs {
		return nil, fleet.Sample{}, bad
	}
	return nodes, batch.Sample, nil
}
