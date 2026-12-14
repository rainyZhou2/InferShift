package routing

import (
	"cmp"
	"regexp"
	"slices"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/platform"
)

type Site struct {
	Cluster, Zone, Cloud          string
	RTTms, MicrosPerK, TransferMS int64
}

type Policy struct {
	Version                          int64
	Strategy                         string
	TTFTms, TPOTms, MaxKV, QueueMS   int64
	AllowPD, CrossRegion, CrossCloud bool
	Sites                            []Site
}

type Query struct {
	RequestID, Model, Version, Origin, Mode, Prefix string
	Input, Output, Priority                         int64
}

type Signal struct {
	At, Tokens, PrefixTokens int64
	Prefix                   string
}

type Node struct {
	SingleToken bool `json:",omitempty"`
	platform.Target
	Active, KV, TTFTms, TPOTms, Predicted int64
	Forecast                              bool
	Signal                                Signal
}

type Path struct {
	Target, Decode, Cluster, Pool, Zone, Cloud                                  string
	Active, Tokens, KV, TTFTms, TPOTms, RTTms, Micros, Reuse, Predicted, Weight int64
	TokenSample, Forecast                                                       bool
	Score                                                                       int64
}

type Result struct {
	At, Version                  int64
	RequestID, Strategy, Verdict string
	Paths                        []Path
	Rejected                     map[string]int
}

type Score func(Path, Query, Policy) int64

type Scheduler struct{ scores map[string]Score }

func NewScheduler() Scheduler {
	return Scheduler{map[string]Score{
		"least-request": func(c Path, _ Query, _ Policy) int64 { return c.Active },
		"least-token":   func(c Path, _ Query, _ Policy) int64 { return c.Tokens },
		"kv-aware":      func(c Path, _ Query, _ Policy) int64 { return c.KV },
		"prefix":        func(c Path, q Query, _ Policy) int64 { return q.Input - c.Reuse },
		"topology":      func(c Path, _ Query, _ Policy) int64 { return c.RTTms },
		"slo":           func(c Path, _ Query, p Policy) int64 { return pressure(c, p) },
		"cost":          func(c Path, _ Query, _ Policy) int64 { return c.Micros },
		"priority":      func(c Path, q Query, p Policy) int64 { return q.Priority*pressure(c, p) + (3-q.Priority)*c.KV*10 },
		"predictive":    func(c Path, _ Query, _ Policy) int64 { return c.Predicted },
		"hybrid": func(c Path, q Query, p Policy) int64 {
			return pressure(c, p)*(q.Priority+1) + c.KV*10 + min(c.Active, 1000) + c.RTTms + min(c.Micros, 1000) + (q.Input-c.Reuse)*500/q.Input
		},
	}}
}

// Register is called during composition, before the scheduler serves requests.
func (s Scheduler) Register(name string, score Score) error {
	if !model.ID.MatchString(name) || s.scores[name] != nil || score == nil {
		return model.Fail(400, "invalid-strategy")
	}
	s.scores[name] = score
	return nil
}
func pressure(c Path, p Policy) int64 { return max(c.TTFTms*1000/p.TTFTms, c.TPOTms*1000/p.TPOTms) }

func (s Scheduler) valid(p Policy) bool {
	if s.scores[p.Strategy] == nil || p.Version < 0 || p.Version >= model.MaxInt || p.TTFTms < 1 || p.TTFTms > 60000 || p.TPOTms < 1 || p.TPOTms > 60000 || p.MaxKV < 1 || p.MaxKV > 100 || p.QueueMS < 0 || p.QueueMS > 5000 || len(p.Sites) == 0 || len(p.Sites) > planner.MaxAtomicTargets {
		return false
	}
	seen := map[string]bool{}
	for _, site := range p.Sites {
		if seen[site.Cluster] || !model.ID.MatchString(site.Cluster) || !model.ID.MatchString(site.Zone) || !model.ID.MatchString(site.Cloud) || site.RTTms < 1 || site.RTTms > 60000 || site.TransferMS < 0 || site.TransferMS > 60000 || site.MicrosPerK < 1 || site.MicrosPerK > 1e9 {
			return false
		}
		seen[site.Cluster] = true
	}
	return true
}

var validVersion = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,62}$`).MatchString

func (q Query) valid() bool {
	return model.ID.MatchString(q.RequestID) && model.ID.MatchString(q.Model) && validVersion(q.Version) && model.ID.MatchString(q.Origin) && (q.Prefix == "" || model.ID.MatchString(q.Prefix)) && q.Input > 0 && q.Input <= 1e6 && q.Output > 0 && q.Output <= 1e6 && q.Priority >= 0 && q.Priority <= 3 && (q.Mode == "unified" || q.Mode == "split" || q.Mode == "auto")
}

func (s Scheduler) Schedule(p Policy, q Query, nodes []Node, now int64) Result {
	return s.schedule(p, q, nodes, now, nil)
}
func (s Scheduler) schedule(p Policy, q Query, nodes []Node, now int64, versions []string) Result {
	r := Result{At: now, Version: p.Version, RequestID: q.RequestID, Strategy: p.Strategy, Verdict: "UNKNOWN", Paths: []Path{}, Rejected: map[string]int{}}
	if !s.valid(p) || !q.valid() {
		r.Rejected["configuration"]++
		return r
	}
	sites := make(map[string]Site, len(p.Sites))
	for _, x := range p.Sites {
		sites[x.Cluster] = x
	}
	origin, ok := sites[q.Origin]
	if !ok {
		r.Rejected["origin"]++
		r.Verdict = "BLOCKED"
		return r
	}
	eligible := make([]Node, 0, len(nodes))
	decoders := map[string][]Node{}
	for _, n := range nodes {
		site, ok := sites[n.Cluster]
		switch {
		case n.Model != q.Model || n.Version != q.Version && !slices.Contains(versions, n.Version):
			r.Rejected["model"]++
		case !ok || site.Zone != n.Zone || !p.CrossRegion && site.Zone != origin.Zone || !p.CrossCloud && site.Cloud != origin.Cloud:
			r.Rejected["residency"]++
		case n.Until <= now || n.TTFTms <= 0 || n.TPOTms <= 0 && !(q.Output == 1 && n.SingleToken && n.TPOTms == 0):
			r.Rejected["telemetry"]++
		case n.Ready < 1 || n.Weight < 1 || n.Weight > 100 || n.GPUs < 1 || n.MemoryMiB < 1:
			r.Rejected["capacity"]++
		case n.KV >= p.MaxKV:
			r.Rejected["kv"]++
		case n.Stage == "unified" && q.Mode != "split":
			eligible = append(eligible, n)
		case !p.AllowPD || site.TransferMS == 0 || q.Mode == "unified":
			r.Rejected["stage"]++
		case n.Stage == "prefill":
			eligible = append(eligible, n)
		case n.Stage == "decode":
			decoders[n.Cluster] = append(decoders[n.Cluster], n)
		default:
			r.Rejected["stage"]++
		}
	}
	for _, n := range eligible {
		site := sites[n.Cluster]
		var matches []Node
		if n.Stage == "unified" {
			matches = []Node{n}
		} else {
			matches = decoders[n.Cluster]
		}
		paired := false
		for _, d := range matches {
			if n.Pool != d.Pool || n.Engine != d.Engine || n.Version != d.Version {
				continue
			}
			paired = true
			c := combine(n, d, site, q, now)
			switch {
			case c.TTFTms > p.TTFTms || c.TPOTms > p.TPOTms:
				r.Rejected["slo"]++
			case p.Strategy == "predictive" && !c.Forecast || p.Strategy == "least-token" && !c.TokenSample:
				r.Rejected["telemetry"]++
			default:
				c.Score = s.scores[p.Strategy](c, q, p)
				r.Paths = append(r.Paths, c)
			}
			if len(r.Paths) > planner.MaxAtomicTargets {
				r.Rejected["search-limit"]++
				r.Paths = []Path{}
				return r
			}
		}
		if !paired {
			r.Rejected["missing-decode"]++
		}
	}
	slices.SortFunc(r.Paths, func(a, b Path) int {
		return cmp.Or(cmp.Compare(a.Score, b.Score), cmp.Compare(b.Weight, a.Weight), cmp.Compare(a.Target, b.Target), cmp.Compare(a.Decode, b.Decode))
	})
	if len(r.Paths) > 0 {
		r.Verdict = "CANDIDATE"
	} else if len(nodes) > 0 && r.Rejected["telemetry"] == 0 {
		r.Verdict = "BLOCKED"
	}
	return r
}

func combine(n, d Node, site Site, q Query, now int64) Path {
	c := Path{Target: n.ID, Cluster: n.Cluster, Pool: n.Pool, Zone: n.Zone, Cloud: site.Cloud, Weight: min(n.Weight, d.Weight),
		Active: max(n.Active, d.Active), KV: max(n.KV, d.KV), TTFTms: n.TTFTms + site.RTTms, TPOTms: d.TPOTms, RTTms: site.RTTms,
		Micros: ((q.Input+q.Output)*site.MicrosPerK + 999) / 1000, Forecast: n.Forecast && d.Forecast, Predicted: max(n.Predicted, d.Predicted)}
	if n.Stage == "prefill" {
		c.Decode = d.ID
		c.TTFTms += site.TransferMS
	}
	fresh := func(signal Signal) bool { return signal.At > 0 && signal.At <= now && now-signal.At < 30 }
	if fresh(n.Signal) && fresh(d.Signal) {
		c.TokenSample = true
		c.Tokens = n.Signal.Tokens
		if c.Decode != "" {
			c.Tokens += d.Signal.Tokens
		}
	}
	if fresh(n.Signal) && q.Prefix != "" && q.Prefix == n.Signal.Prefix {
		c.Reuse = min(q.Input, n.Signal.PrefixTokens)
	}
	return c
}
