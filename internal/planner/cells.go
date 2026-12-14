package planner

import "infershift/internal/model"

// MaxTopologyPools bounds sources in an ordinary cell and pools in a
// read-only partition. An atomic group may span the entire snapshot.
const MaxTopologyPools = 32

func (p Policy) routeCells(limits []model.Limit, perIngress int) (map[string][]string, bool) {
	groups := map[string][]string{}
	seen := make(map[string]bool, len(limits))
	for _, l := range limits {
		route := l.Route()
		if seen[route] || len(p.Regional) > 0 && (p.Regional[l.Ingress] == "" || len(groups[l.Ingress]) >= perIngress) {
			return nil, false
		}
		seen[route] = true
		groups[l.Ingress] = append(groups[l.Ingress], route)
	}
	return groups, true
}

func (p Policy) Cells(limits []model.Limit, charges, sources int) (map[string][]string, bool) {
	if !FitsCell(len(limits), charges) || sources < 0 || sources > MaxTopologyPools {
		return nil, false
	}
	groups, ok := p.routeCells(limits, 16)
	if !ok {
		return nil, false
	}
	if len(p.Regional) == 0 && sources == 0 {
		return groups, true
	}
	pools := map[string]bool{}
	for _, l := range limits {
		pools[l.Pool] = true
	}
	keys := 2*len(limits) + charges + len(pools) + 2*sources
	if len(p.Regional) > 0 {
		keys += 2*len(pools) + len(groups)
	}
	return groups, keys <= 100
}
