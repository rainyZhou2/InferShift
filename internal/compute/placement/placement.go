package placement

import (
	"cmp"
	"slices"
)

type Group struct{ GPUs, Nodes, Replicas int64 }

// A rank must fit one host, and ranks of a distributed group must occupy distinct hosts.
func Pack(capacities []int64, requests []Group) ([]int64, bool) {
	var bins [257]int64
	for _, n := range capacities {
		if n < 0 || n > 256 {
			return nil, false
		}
		bins[n]++
	}
	var units [65]int64
	distributed := make([]Group, 0)
	for _, g := range requests {
		if g.GPUs < 1 || g.GPUs > 64 || g.Nodes < 1 || g.Nodes > 8 || g.GPUs%g.Nodes != 0 || g.Replicas < 0 || g.Replicas > 256 {
			return nil, false
		}
		if g.Nodes == 1 {
			units[g.GPUs] += g.Replicas
			continue
		}
		if g.Replicas > 1 {
			return nil, false
		}
		if g.Replicas == 1 {
			distributed = append(distributed, g)
		}
	}
	slices.SortFunc(distributed, func(a, b Group) int {
		return cmp.Or(cmp.Compare(b.GPUs/b.Nodes, a.GPUs/a.Nodes), cmp.Compare(b.Nodes, a.Nodes))
	})
	for n := 64; n > 0; n-- {
		for len(distributed) > 0 && distributed[0].GPUs/distributed[0].Nodes == int64(n) {
			g := distributed[0]
			distributed = distributed[1:]
			var used [8]int
			for j, size := 0, 256; j < int(g.Nodes); j++ {
				for size >= n && bins[size] == 0 {
					size--
				}
				if size < n {
					return nil, false
				}
				bins[size]--
				used[j] = size
			}
			for _, size := range used[:g.Nodes] {
				bins[size-n]++
			}
		}
		for size := n; size < len(bins) && units[n] > 0; size++ {
			for bins[size] > 0 && units[n] > 0 {
				count := min(units[n], int64(size/n))
				bins[size]--
				bins[size-int(count)*n]++
				units[n] -= count
			}
		}
		if units[n] > 0 {
			return nil, false
		}
	}
	free := make([]int64, 0, len(capacities))
	for n, count := range bins {
		for range count {
			free = append(free, int64(n))
		}
	}
	return free, true
}
