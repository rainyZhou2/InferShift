package planner

import "infershift/internal/model"

type route struct {
	class                 Class
	pool                  Pool
	profile               Profile
	cold, retry, duration int64
}

func newRoute(a Class, p Pool, h Profile, s Snapshot, lost map[string]bool, deadline int64) route {
	cold := a.Input
	if !s.SourceLost {
		for _, block := range p.Prefix[a.Name] {
			if !block.Confirmed || block.Key != p.Key || block.Until < deadline || lost[block.Cache] {
				break
			}
			cold = max(1, cold-block.Tokens)
		}
	}
	return route{a, p, h, cold, a.RetryPermille, h.TTFTms + (a.Output-1)*h.TPOTms}
}

func multiply(x, y int64) int64 {
	if x > 0 && y > model.MaxInt/x {
		return model.MaxInt + 1
	}
	return x * y
}

type routeLoad struct {
	attempts, active int64
}

func (r *route) load(n int64) routeLoad {
	attempts := n + (n*r.retry+999)/1000
	active := attempts*(r.duration/1000) + (attempts*(r.duration%1000)+999)/1000
	return routeLoad{attempts, active}
}

func (r *route) cost(load routeLoad, kind string) int64 {
	switch kind {
	case "PREFILL":
		return multiply(load.attempts, r.cold)
	case "DECODE":
		return multiply(load.attempts, r.class.Output)
	case "LINK":
		return multiply(load.attempts, r.profile.WireBytes)
	case "KV":
		return multiply(load.active, r.profile.KVBytes)
	case "JOINT":
		return multiply(load.attempts, r.profile.JointCost)
	default:
		return model.MaxInt + 1
	}
}

func (r *route) limit(n int64, load routeLoad, kind string) model.Limit {
	return model.Limit{Pool: r.pool.ID, Ingress: r.pool.Ingress, Class: r.class.Name, RPS: n, Retry: load.attempts - n, InFlight: load.active, Bottleneck: kind}
}
