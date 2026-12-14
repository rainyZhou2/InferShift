package simulation

import (
	"context"
	"infershift/internal/model"
	"infershift/internal/planner"
	"math/rand/v2"
	"slices"
)

const tick int64 = 10

type Arrival struct{ AtMS, Input, Output, CancelMS int64 }
type Scenario struct {
	RequestID, Snapshot, Class, Failure                          string
	RPS, Seconds, FailureSec, DownSec, DeadlineMS, Retries, Seed int64
	Trace                                                        []Arrival
}
type Point struct{ Second, Completed, Queue, Running, KVBytes int64 }
type Metrics struct {
	Evictions, MediaTokens, CollectiveBytes                                                int64                  `json:",omitempty"`
	Groups                                                                                 map[string]*GroupStats `json:",omitempty"`
	HandoffBytes, Handoffs                                                                 int64                  `json:",omitempty"`
	Logical, Attempts, Retries, Delivered, Good, Rejected, Timeout, Interrupted, Cancelled int64
	TTFT99, TPOT99, PeakKV, PeakQueue, PrefillTokens, ReusedTokens, GeneratedTokens        int64
	Series                                                                                 []Point
	ByPool                                                                                 map[string]int64
}
type Result struct {
	State, Reason                           string `json:",omitempty"`
	Scenario                                Scenario
	Policy, Calibration, TraceHash, Version string
	Predicted, Cold                         Metrics
}

func prepare(b planner.Bundle, s Scenario) (planner.Class, []Arrival, error) {
	if !model.ID.MatchString(s.RequestID) || s.Snapshot != model.Hash(b.Snapshot) {
		return planner.Class{}, nil, model.Fail(409, "snapshot-mismatch")
	}
	if b.Validate() != "" || !b.Snapshot.Complete || b.Until() <= b.Snapshot.AsOf || b.Snapshot.SkewMS > b.Policy.MaxSkewMS || b.Snapshot.SourceLost && (!b.Snapshot.ColdFallback || b.Snapshot.UpstreamRPS == 0) {
		return planner.Class{}, nil, model.Fail(422, "invalid-snapshot")
	}
	ci := slices.IndexFunc(b.Policy.Classes, func(a planner.Class) bool { return a.Name == s.Class })
	_, known := b.Snapshot.Graph[s.Failure]
	if !known || ci < 0 || s.Seconds < 5 || s.Seconds > 180 || s.RPS < 1 || s.RPS > 4000 || s.FailureSec < 0 || s.Retries < 0 || s.Seed < 0 || s.FailureSec >= s.Seconds || s.DownSec < 1 || s.DownSec > 180 || s.DeadlineMS < 100 || s.DeadlineMS > 60000 || s.Retries > 3 || len(s.Trace) > 20000 || len(s.Trace) == 0 && s.RPS*s.Seconds > 20000 {
		return planner.Class{}, nil, model.Fail(400, "invalid-scenario")
	}
	class := b.Policy.Classes[ci]
	if class.Session != "new" && class.Session != "replayable" {
		return planner.Class{}, nil, model.Fail(422, "not-replayable")
	}
	arrivals := s.Trace
	if len(arrivals) == 0 {
		rand := rand.New(rand.NewPCG(uint64(s.Seed), 41))
		for i := int64(0); i < s.RPS*s.Seconds; i++ {
			arrivals = append(arrivals, Arrival{(i*1000 + rand.Int64N(1000)) / s.RPS, class.Input, class.Output, 0})
		}
	}
	for i, a := range arrivals {
		if a.AtMS < 0 || a.CancelMS < 0 || a.AtMS >= s.Seconds*1000 || i > 0 && a.AtMS < arrivals[i-1].AtMS || a.Input < 1 || a.Output < 1 || a.Input > class.Input || a.Output > class.Output || a.CancelMS > 0 && a.CancelMS < a.AtMS {
			return planner.Class{}, nil, model.Fail(400, "invalid-trace")
		}
	}
	return class, arrivals, nil
}

func needsShare(b planner.Bundle) bool {
	for _, resource := range b.Snapshot.Resources {
		if resource.Partition != "" {
			return true
		}
	}
	return false
}

func Run(ctx context.Context, b planner.Bundle, s Scenario) (Result, error) {
	class, arrivals, err := prepare(b, s)
	if err != nil {
		return Result{}, err
	}
	result := Result{Scenario: s, Version: "batch-10ms-v1", Policy: model.Hash(b.Policy), Calibration: model.Hash(b.Calibration), TraceHash: model.Hash(arrivals)}
	result.Scenario.Trace = []Arrival{}
	if needsShare(b) {
		result.State, result.Reason = "UNKNOWN", "partition-unavailable"
		result.Predicted = Metrics{Series: []Point{{}}, ByPool: map[string]int64{}}
		result.Cold = result.Predicted
		return result, nil
	}
	for _, cold := range []bool{false, true} {
		e := newEngine(b, class, s, cold)
		if len(e.routes) == 0 || len(e.routes) > 128 {
			return Result{}, model.Fail(422, "no-calibrated-route")
		}
		m, err := e.play(ctx, arrivals)
		if err != nil {
			return Result{}, err
		}
		if m.Delivered == 0 {
			result.State, result.Reason = "UNKNOWN", "insufficient-samples"
		}
		if cold {
			result.Cold = m
		} else {
			result.Predicted = m
		}
	}
	return result, nil
}

type resource struct {
	normal, derated                    int64
	id                                 string
	kind                               string
	capacity, available, held, backlog int64
	affected                           bool
}
type route struct {
	cache                         cache
	prefillFree                   []int64
	decodeBudget                  int64
	limits                        map[string]*RouteUsage
	protected                     []*resource
	eligible                      map[string]bool
	rate                          int64
	hardware                      Hardware
	replicaFree                   []int64
	memory, held, network, budget int64
	rank                          int
	pool                          planner.Pool
	profile                       planner.Profile
	resources                     []*resource
	running, unprotected          int64
	affected                      bool
	credits                       int64
}
type job struct {
	cost ContextCost
	flow
	limit            *RouteUsage
	handoff          handoff
	blocked          *Counterexample
	slotUS, slotRate int64
	sequence         int64
	stage            *Stage
	lastPool         string
	prefilling       bool
	kv               int64
	replica          *int64
	Arrival
	path                                                            *route
	ready, admitted, first, last, attempts, wire, prompt, generated int64
}
type engine struct {
	labels       []flow
	replay       *trajectory
	spec         Experiment
	strategy     string
	cursor       int
	events       map[int64]map[string]bool
	b            planner.Bundle
	class        planner.Class
	scenario     Scenario
	cold, failed bool
	evicted      map[string]bool
	routes       []*route
	resources    map[string]*resource
	ttft, tpot   []int64
	m            Metrics
}

func newEngine(b planner.Bundle, a planner.Class, s Scenario, cold bool, traffic ...Traffic) *engine {
	e := &engine{b: b, class: a, scenario: s, cold: cold, resources: map[string]*resource{}}
	e.m.ByPool = map[string]int64{}
	e.evicted = map[string]bool{}
	selected := map[string]bool{a.Name: true}
	for _, t := range traffic {
		selected[t.Class] = true
	}
	if len(traffic) > 0 {
		e.m.Groups = map[string]*GroupStats{}
	}
	for k, r := range b.Snapshot.Resources {
		v := &resource{id: k, kind: r.Kind, capacity: max(0, r.Capacity-r.Protected-r.Pending), backlog: r.Backlog}
		if r.Kind == "KV" {
			v.capacity = max(0, v.capacity-v.backlog)
		}
		e.resources[k] = v
		if len(traffic) > 0 {
			e.resources["@"+k] = &resource{id: k, kind: r.Kind, capacity: r.Protected}
		}
	}
	for _, p := range b.Snapshot.Pools {
		h, ok := b.Calibration.Profiles[p.Key]
		if !ok || h.MaxRPS <= h.ErrorRPS {
			continue
		}
		eligible := map[string]bool{}
		for _, class := range b.Policy.Classes {
			if selected[class.Name] && planner.Eligible(p, class) && class.Input <= h.MaxInput && class.Output <= h.MaxOutput {
				eligible[class.Name] = true
			}
		}
		if len(eligible) == 0 {
			continue
		}
		r := &route{eligible: eligible, rank: len(e.routes), pool: b.Policy.EffectivePool(p), profile: h, rate: h.MaxRPS - h.ErrorRPS}
		for _, k := range p.Resources {
			r.resources = append(r.resources, e.resources[k])
			if len(traffic) > 0 {
				r.protected = append(r.protected, e.resources["@"+k])
			}
		}
		e.routes = append(e.routes, r)
	}
	return e
}

func (e *engine) admit(j *job, now int64) {
	var best *route
	var replica, source *int64
	for _, r := range e.routes {
		serviceMS := r.profile.TTFTms + r.hardware.RTTMS + (j.Output-1)*r.profile.TPOTms
		if !r.eligible[j.class] || e.failed && r.affected || r.credits < 100 || now-j.AtMS+serviceMS >= e.scenario.DeadlineMS || !r.permits(j, now, e.replay) {
			continue
		}
		if e.spec.MaxBatch > 0 && r.running >= e.spec.MaxBatch {
			continue
		}
		kv, sourceBytes := r.reserve(j)
		if r.hardware.GPUs > 0 && (r.memory-r.held < kv || kv > 1e12) {
			continue
		}
		fits := true
		for _, k := range r.lane(j) {
			if k.kind == "KV" && k.held+kv > k.capacity || k.kind == "JOINT" && k.available < r.profile.JointCost {
				cost := r.profile.JointCost
				if k.kind == "KV" {
					cost = kv
				}
				if e.replay != nil && e.replay.stage >= 0 && j.blocked == nil && cost > k.capacity {
					j.blocked = &Counterexample{Reason: "resource-budget", Pool: r.pool.ID, Resource: k.id, AtMS: now, ArrivalMS: j.AtMS, Sequence: j.sequence, Actual: cost, Limit: k.capacity}
				}
				fits = false
				break
			}
		}
		if fits && (best == nil || e.preferred(j, r, best, now)) {
			slot := fitReplica(r.replicaFree, kv-sourceBytes)
			src := fitReplica(r.prefillFree, sourceBytes)
			if slot == nil && len(r.replicaFree) > 0 || sourceBytes > 0 && src == nil {
				continue
			}
			best, replica, source = r, slot, src
		}
	}
	if best == nil {
		return
	}
	r := best
	j.blocked = nil
	if !j.protected && r.limits[j.class] != nil {
		j.limit = r.limits[j.class]
		t := e.replay
		j.slotRate, j.slotUS = j.limit.nextSlot(j, now, t.check.Stages[t.stage].StartMS)
	}
	j.path = r
	kv, sourceBytes := r.reserve(j)
	j.kv = kv
	j.handoff = handoff{source: source, bytes: sourceBytes, remaining: sourceBytes}
	if source != nil {
		*source -= sourceBytes
	}
	r.held += j.kv
	j.replica = replica
	if j.replica != nil {
		*j.replica -= j.kv - sourceBytes
	}
	e.cursor = (r.rank + 1) % len(e.routes)
	j.ready = now + r.hardware.RTTMS
	r.running++
	if !j.protected {
		r.unprotected++
	}
	r.credits -= 100
	j.admitted = now
	for _, k := range r.lane(j) {
		switch k.kind {
		case "KV":
			k.held += j.kv
		case "JOINT":
			k.available -= r.profile.JointCost
		}
	}
	j.prefilling = false
	j.wire = r.profile.WireBytes + j.cost.MediaBytes
	e.m.MediaTokens += j.cost.MediaTokens
	j.attempts++
	e.m.Attempts++
	if j.attempts > 1 {
		e.m.Retries++
	}
	e.admitStage(j, now)
}
func (e *engine) prompt(j *job, r *route, now int64) int64 {
	prompt := j.Input
	if len(e.spec.Contexts) > 0 {
		if !e.cold && e.replay == nil {
			if el := r.cache.entries[j.cost.Prefix]; el != nil {
				row := el.Value.(residency)
				if row.until > now {
					return max(1, prompt-row.tokens)
				}
			}
		}
		return prompt
	}
	if !e.cold && !e.b.Snapshot.SourceLost {
		for _, block := range r.pool.Prefix[j.class] {
			if !block.Confirmed || block.Key != r.pool.Key || block.Until <= e.b.Snapshot.AsOf+now/1000 || e.evicted[block.Cache] {
				break
			}
			prompt = max(1, prompt-block.Tokens)
		}
	}
	return prompt
}

func (j *job) release(now int64) {
	if j.path == nil {
		return
	}
	j.releaseSource()
	j.path.running--
	if !j.protected {
		j.path.unprotected--
	}
	if j.limit != nil {
		j.limit.running--
		j.limit = nil
	}
	if j.stage != nil {
		j.stage.LastReleaseMS = now
		j.stage = nil
	}
	j.lastPool = j.path.pool.ID
	j.path.held -= j.kv
	if j.replica != nil {
		*j.replica += j.kv
		j.replica = nil
	}
	for _, r := range j.path.lane(j) {
		if r.kind == "KV" {
			r.held -= j.kv
		}
	}
	j.path = nil
}
func (r *route) spend(j *job, kind string, n int64) int64 {
	if kind == "LINK" {
		n = min(n, r.network)
	} else if kind == "DECODE" && r.hardware.Split != nil {
		n = min(n, r.decodeBudget)
	} else {
		n = min(n, r.budget)
	}
	for _, k := range r.lane(j) {
		if k.kind == kind {
			n = min(n, k.available)
		}
	}
	for _, k := range r.lane(j) {
		if k.kind == kind {
			k.available -= n
		}
	}
	if kind == "LINK" {
		r.network -= n
	} else if kind == "DECODE" && r.hardware.Split != nil {
		r.decodeBudget -= n
	} else {
		r.budget -= n
	}
	return n
}

func (e *engine) advance(j *job, now int64) bool {
	deadline := j.AtMS + e.scenario.DeadlineMS
	if j.CancelMS > 0 && j.CancelMS < deadline && now >= j.CancelMS {
		e.m.Cancelled++
		return true
	}
	if now >= deadline {
		if j.blocked != nil && e.replay.check.First == nil {
			e.replay.check.First = j.blocked
		}
		e.violation(j, deadline, "deadline", "", deadline-j.AtMS, e.scenario.DeadlineMS)
		switch {
		case j.generated > 0:
			e.m.Interrupted++
		case j.attempts == 0:
			e.m.Rejected++
		default:
			e.m.Timeout++
		}
		return true
	}
	if j.path != nil && e.failed && j.path.affected {
		return e.retry(j, now)
	}
	if j.ready > now {
		return false
	}
	if j.path == nil {
		e.admit(j, now)
		if j.path == nil {
			return false
		}
	}
	r := j.path
	if now < j.ready {
		return false
	}
	if j.wire > 0 {
		j.wire -= r.spend(j, "LINK", j.wire)
		return false
	}
	ttftFloor, tpotFloor, chunk, collective := r.profileFor(j)
	if !j.prefilling {
		j.prompt = e.prompt(j, r, now)
	}
	if j.prompt > 0 {
		n := r.spend(j, "PREFILL", min(chunk, j.prompt))
		if n > 0 && !j.prefilling {
			e.m.ReusedTokens += j.Input - j.prompt
			e.m.CollectiveBytes += collective
			if el := r.cache.entries[j.cost.Prefix]; el != nil && j.Input > j.prompt {
				r.cache.order.MoveToFront(el)
			}
			j.prefilling = true
		}
		j.prompt -= n
		e.m.PrefillTokens += n
		return false
	}
	if e.transfer(j, now) {
		return false
	}
	if now < j.admitted+ttftFloor+r.hardware.RTTMS+j.handoff.delay || j.generated > 0 && now < j.last+tpotFloor && r.hardware.Performance != nil || j.generated > 0 && now < j.first+j.generated*tpotFloor {
		return false
	}
	if e.scenarioRetry(j, now) {
		return e.retry(j, now)
	}
	tokens := int64(1)
	if j.generated > 0 {
		tokens = min(j.Output-j.generated, 1+(now-j.first)/tpotFloor-j.generated, (tick+tpotFloor-1)/tpotFloor)
	}
	emitted := r.spend(j, "DECODE", tokens)
	if emitted == 0 {
		return false
	}
	if j.generated == 0 {
		j.first = now
	}
	e.m.GeneratedTokens += emitted
	j.generated += emitted
	j.last = now
	if j.generated < j.Output {
		return false
	}
	ttft := j.first - j.AtMS
	e.ttft = append(e.ttft, ttft)
	var tpot int64
	if j.Output > 1 {
		tpot = (j.last - j.first + j.Output - 2) / (j.Output - 1)
		e.tpot = append(e.tpot, tpot)
	}
	good := ttft <= e.b.Policy.TTFTms && tpot <= e.b.Policy.TPOTms
	if len(e.labels) > 0 {
		group := e.m.Groups[j.group()]
		group.Delivered++
		if good {
			group.Good++
		}
		if j.stage != nil && j.admitted >= j.stage.StartMS {
			j.stage.Groups[j.group()]++
		}
	}
	if good {
		e.m.Good++
	} else if ttft > e.b.Policy.TTFTms {
		e.violation(j, now, "ttft", "", ttft, e.b.Policy.TTFTms)
	} else {
		e.violation(j, now, "tpot", "", tpot, e.b.Policy.TPOTms)
	}
	e.m.Delivered++
	e.remember(j, now)
	if j.stage != nil && !j.protected {
		j.stage.Delivered++
	}
	e.m.ByPool[r.pool.ID]++
	return true
}

func (e *engine) retry(j *job, now int64) bool {
	j.release(now)
	if j.generated > 0 {
		e.m.Interrupted++
		e.violation(j, now, "interrupted", "", j.generated, j.Output)
		return true
	}
	if j.attempts > e.scenario.Retries {
		e.m.Rejected++
		e.violation(j, now, "retry-limit", "", j.attempts, e.scenario.Retries)
		return true
	}
	j.ready = now + (50 << j.attempts)
	return false
}
func percentile(values []int64) int64 {
	if len(values) == 0 {
		return 0
	}
	slices.Sort(values)
	return values[(len(values)*99-1)/100]
}

func (e *engine) play(ctx context.Context, arrivals []Arrival) (Metrics, error) {
	s := e.scenario
	if e.events == nil {
		e.events = (Experiment{Scenario: s}).schedule(e.b.Snapshot.Graph)
	}
	e.m.Logical = int64(len(arrivals))
	active := make([]*job, 0)
	index, completed := 0, int64(0)
	steps := 0
	for now := int64(0); now <= s.Seconds*1000+s.DeadlineMS+tick; now += tick {
		steps += len(active)
		if ctx.Err() != nil || steps > 16000000 {
			return Metrics{}, model.Fail(503, "simulation-timeout")
		}
		if lost, ok := e.events[now]; ok {
			e.apply(lost)
		}
		e.updateStage(now)
		for _, r := range e.routes {
			r.network = model.MaxInt
			if r.hardware.LinkMBps > 0 {
				r.network = r.hardware.LinkMBps * 10000
			}
			r.budget = model.MaxInt
			if e.spec.BatchTokens > 0 {
				r.budget = e.spec.BatchTokens
			}
			r.decodeBudget = r.budget
			rate := r.rate
			r.credits = min(rate+99, r.credits+rate)
			if e.failed && r.affected {
				r.credits = 0
			}
		}
		for _, k := range e.resources {
			if k.kind != "KV" {
				if e.failed && k.affected {
					k.available = 0
					continue
				}
				part := now / tick % 100
				n := k.capacity/100 + (k.capacity%100*(part+1))/100 - (k.capacity%100*part)/100
				paid := min(n, k.backlog)
				k.backlog -= paid
				if k.kind == "JOINT" {
					k.available = min(k.capacity, k.available+n-paid)
				} else {
					k.available = n - paid
				}
			}
		}
		for index < len(arrivals) && arrivals[index].AtMS <= now {
			active = append(active, e.newJob(arrivals[index], index))
			index++
		}
		next := active[:0]
		waiting := int64(0)
		for _, j := range active {
			if e.advance(j, now) {
				j.release(now)
				continue
			}
			if j.path == nil {
				waiting++
			}
			next = append(next, j)
		}
		active = next
		kv := int64(0)
		for _, k := range e.resources {
			if k.kind == "KV" {
				kv += k.held
			}
		}
		if e.m.CollectiveBytes > model.MaxInt {
			return Metrics{}, model.Fail(422, "collective-out-of-range")
		}
		if e.m.HandoffBytes > model.MaxInt {
			return Metrics{}, model.Fail(422, "handoff-out-of-range")
		}
		if kv > model.MaxInt {
			return Metrics{}, model.Fail(422, "kv-out-of-range")
		}
		e.m.PeakKV = max(e.m.PeakKV, kv)
		e.m.PeakQueue = max(e.m.PeakQueue, waiting)
		if now%1000 == 0 {
			e.m.Series = append(e.m.Series, Point{now / 1000, e.m.Delivered - completed, waiting, int64(len(active)) - waiting, kv})
			completed = e.m.Delivered
			if index == len(arrivals) && len(active) == 0 {
				break
			}
		}
	}
	if point := e.m.Series[len(e.m.Series)-1]; point.Queue+point.Running != 0 {
		e.m.Series = append(e.m.Series, Point{Second: point.Second + 1, Completed: e.m.Delivered - completed})
	}
	for _, group := range e.m.Groups {
		group.bounds()
	}
	e.m.TTFT99 = percentile(e.ttft)
	e.m.TPOT99 = percentile(e.tpot)
	return e.m, nil
}
