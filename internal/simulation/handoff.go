package simulation

type Split struct {
	PrefillGPUs, HandoffMS int64
}

// The simulated cache is replicated, so a hit cannot depend on a particular
// active replica. Charge its page-aligned capacity on every replica.
func (h Hardware) freeBytes() int64 {
	perReplica := h.TP*h.PP*h.MemoryMiB*1048576 - h.ParametersM*1000000*h.WeightBits/8
	if h.Performance != nil {
		perReplica -= h.pages(h.Performance.CacheTokens)
	}
	return max(0, perReplica)
}

func (r *route) configure(h Hardware) {
	r.hardware = h
	group := h.TP * h.PP
	replicas := h.GPUs / group
	perReplica := h.freeBytes()
	r.memory = replicas * perReplica
	free := make([]int64, replicas)
	for i := range free {
		free[i] = perReplica
	}
	if h.Split != nil {
		n := h.Split.PrefillGPUs / group
		r.prefillFree, free = free[:n], free[n:]
	}
	r.replicaFree = free
}

func (h Hardware) pages(tokens int64) int64 {
	return (tokens + h.PageTokens - 1) / h.PageTokens * h.PageTokens * h.KVBytesPerToken
}

func (r *route) reserve(j *job) (int64, int64) {
	h := r.hardware
	if h.GPUs == 0 {
		return r.profile.KVBytes, 0
	}
	decode := h.pages(j.Input + j.Output)
	if h.Split == nil {
		return decode, 0
	}
	source := h.pages(j.Input)
	return decode + source, source
}

func fitReplica(slots []int64, bytes int64) *int64 {
	for i, n := range slots {
		if n >= bytes {
			return &slots[i]
		}
	}
	return nil
}

type handoff struct {
	source                  *int64
	bytes, remaining, delay int64
}

func (j *job) releaseSource() {
	h := &j.handoff
	if h.source == nil {
		return
	}
	*h.source += h.bytes
	j.kv -= h.bytes
	j.path.held -= h.bytes
	for _, k := range j.path.lane(j) {
		if k.kind == "KV" {
			k.held -= h.bytes
		}
	}
	h.source = nil
}

func (e *engine) transfer(j *job, now int64) bool {
	h := &j.handoff
	if h.source == nil {
		return false
	}
	if h.remaining > 0 {
		n := j.path.spend(j, "LINK", h.remaining)
		e.m.HandoffBytes += n
		h.remaining -= n
		h.delay += tick
		if h.remaining == 0 {
			ack := j.path.hardware.Split.HandoffMS
			h.delay += ack
			j.ready = now + tick + ack
		}
		return true
	}
	j.releaseSource()
	e.m.Handoffs++
	return false
}
