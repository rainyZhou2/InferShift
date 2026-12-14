package simulation

import (
	"container/list"
	"infershift/internal/model"
)

// Media tokens are already included in Arrival.Input. Only their extra wire cost is additive.
type ContextCost struct {
	Prefix                                string
	SharedTokens, MediaTokens, MediaBytes int64
}

// A knot is a measured upper latency and lower prefill budget for the full rectangle.
type Knot struct{ Batch, Context, PrefillPerStep, TPOTMS, TTFTMS int64 }
type Surface struct {
	DP, EP, Experts, ActiveExperts        int64
	CollectiveBytes, NVLinkMBps, RDMAMBps int64
	CacheTokens, CacheTTLMS               int64
	Points                                []Knot
}

func (x Experiment) validCosts() bool {
	if len(x.Contexts) == 0 {
		return true
	}
	if len(x.Trace) != len(x.Contexts) || len(x.Traffic) > 0 {
		return false
	}
	prefixes := map[string]int64{}
	for i, c := range x.Contexts {
		if min(c.SharedTokens, c.MediaTokens, c.MediaBytes) < 0 || max(c.SharedTokens, c.MediaTokens) > x.Trace[i].Input || c.SharedTokens+c.MediaTokens > x.Trace[i].Input || c.MediaBytes > 1e9 || (c.MediaTokens > 0) != (c.MediaBytes > 0) {
			return false
		}
		if c.Prefix != "" {
			if !model.ID.MatchString(c.Prefix) || c.SharedTokens == 0 || prefixes[c.Prefix] != 0 && prefixes[c.Prefix] != c.SharedTokens {
				return false
			}
			prefixes[c.Prefix] = c.SharedTokens
		} else if c.SharedTokens > 0 {
			return false
		}
	}
	return true
}
func (h Hardware) covers(x Experiment, arrivals []Arrival) bool {
	p := h.Performance
	if p == nil {
		return true
	}
	if p.DP != h.GPUs/(h.TP*h.PP) || p.EP < 1 || h.TP*p.DP%p.EP != 0 || p.Experts < 1 || p.Experts > 4096 || p.Experts%p.EP != 0 || p.ActiveExperts < 1 || p.ActiveExperts > p.Experts || p.CollectiveBytes < 0 || p.CollectiveBytes > 1e9 || p.NVLinkMBps < 1 || p.RDMAMBps < 1 || max(p.NVLinkMBps, p.RDMAMBps) > 1e7 || p.CacheTokens < 0 || p.CacheTokens > 1e9 || p.CacheTTLMS < 0 || p.CacheTTLMS > 3600000 || (p.CacheTokens > 0) != (p.CacheTTLMS > 0) || len(p.Points) == 0 || len(p.Points) > 64 {
		return false
	}
	if h.freeBytes() == 0 {
		return false
	}
	perAttempt := p.CollectiveBytes * (h.TP + h.PP + p.ActiveExperts)
	if int64(len(arrivals))*(x.Retries+1)*perAttempt > model.MaxInt {
		return false
	}
	var longest int64
	for _, a := range arrivals {
		longest = max(longest, a.Input+a.Output)
	}
	covered := false
	for i, k := range p.Points {
		if min(k.Batch, k.Context, k.PrefillPerStep, k.TPOTMS, k.TTFTMS) < 1 || max(k.TPOTMS, k.TTFTMS) > 60000 || k.Batch > 20000 || k.Context > 20000000 || k.PrefillPerStep > 1e7 {
			return false
		}
		for _, prev := range p.Points[:i] {
			if prev.Batch == k.Batch && prev.Context == k.Context {
				return false
			}
		}
		covered = covered || k.Batch >= x.MaxBatch && k.Context >= longest
	}
	return covered
}

type residency struct {
	key                  string
	tokens, pages, until int64
}
type cache struct {
	order   list.List
	entries map[string]*list.Element
	used    int64
}

func (c *cache) remove(el *list.Element) {
	item := c.order.Remove(el).(residency)
	c.used -= item.pages
	delete(c.entries, item.key)
}
func (e *engine) remember(j *job, now int64) {
	r, p := j.path, j.path.hardware.Performance
	if p == nil || e.cold || j.cost.SharedTokens == 0 || p.CacheTokens < j.cost.SharedTokens {
		return
	}
	c := &r.cache
	if c.entries == nil {
		c.entries = map[string]*list.Element{}
	}
	if old := c.entries[j.cost.Prefix]; old != nil {
		c.remove(old)
	}
	pages := r.hardware.pages(j.cost.SharedTokens)
	for c.used+pages > r.hardware.pages(p.CacheTokens) {
		c.remove(c.order.Back())
		e.m.Evictions++
	}
	c.entries[j.cost.Prefix] = c.order.PushFront(residency{j.cost.Prefix, j.cost.SharedTokens, pages, now + p.CacheTTLMS})
	c.used += pages
}

func (r *route) profileFor(j *job) (ttft, tpot, chunk, wire int64) {
	ttft, tpot, chunk = r.profile.TTFTms, r.profile.TPOTms, 2048
	p := r.hardware.Performance
	if p == nil {
		return
	}
	best := int64(model.MaxInt)
	for _, k := range p.Points {
		if k.Batch >= max(1, r.running) && k.Context >= j.Input+j.Output && k.Batch*k.Context < best {
			best = k.Batch * k.Context
			ttft, tpot, chunk = max(k.TTFTMS, r.profile.TTFTms), max(k.TPOTMS, r.profile.TPOTms), k.PrefillPerStep
		}
	}
	// One expert exchange per active expert and one inter-stage send per boundary.
	external := p.CollectiveBytes * (r.hardware.PP - 1)
	if p.EP > 1 {
		external += (p.CollectiveBytes*p.ActiveExperts*(p.EP-1) + p.EP - 1) / p.EP
	}
	local := p.CollectiveBytes * (r.hardware.TP - 1)
	wire = external + local
	ttft += (external+p.RDMAMBps*1000-1)/(p.RDMAMBps*1000) + (local+p.NVLinkMBps*1000-1)/(p.NVLinkMBps*1000)
	return
}
