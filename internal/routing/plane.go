package routing

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"infershift/internal/authority"
	"infershift/internal/gateway"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/platform"
	"infershift/internal/store"
)

type Regional struct {
	ReadinessTimeoutMS                   int64 `json:",omitempty"`
	Managed                              bool  `json:",omitempty"`
	Domain, PlanID, Ingress, OperatorURI string
	Slots, Queue                         int
	Clients                              map[string]Client
	Backends                             map[string]Backend
}
type Backend struct {
	Chat                                                      *ChatBackend `json:",omitempty"`
	Aliases                                                   []string     `json:",omitempty"`
	FollowRevision                                            bool         `json:",omitempty"`
	URL, Cluster, Model, Stage, Version, Config, Pool, Engine string
	Revision                                                  int64
}
type Client struct {
	Chat                                        bool     `json:",omitempty"`
	Tools                                       []string `json:",omitempty"`
	MaxImages                                   int      `json:",omitempty"`
	Affinity                                    bool     `json:",omitempty"`
	MaxPools                                    int      `json:",omitempty"`
	TokenizerDigest                             string   `json:",omitempty"`
	Class, Origin, Version, Mode, Model, Prefix string
	Versions                                    []string `json:",omitempty"`
	Cohort                                      string   `json:",omitempty"`
}

type Gate interface {
	Handle(context.Context, gateway.Event) error
}

type Plane struct {
	counters  counters
	decoding  chan struct{}
	cfg       Regional
	db        store.Backend
	gate      Gate
	transport http.RoundTripper
	now       func() time.Time
	scheduler Scheduler
	queue     admission
	state     atomic.Pointer[Snapshot]
	mu        sync.Mutex
	breakers  map[string]breaker
}
type breaker struct{ Failures, OpenUntil int64 }

func Origin(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && raw == "https://"+u.Host && u.User == nil && u.Opaque == ""
}
func (r Regional) valid() bool {
	if r.ReadinessTimeoutMS < 0 || r.ReadinessTimeoutMS > 5000 {
		return false
	}
	parts := strings.Split(r.Domain, "/")
	if len(parts) != 3 || parts[2] != "" || !model.ID.MatchString(parts[0]) || !model.ID.MatchString(parts[1]) || !model.ID.MatchString(r.PlanID) || !model.ID.MatchString(r.Ingress) || r.Slots < 1 || r.Slots > 4096 || r.Queue < 0 || r.Queue > 1024 || len(r.Clients) == 0 || len(r.Backends) == 0 || len(r.Backends) > 1024 || r.OperatorURI == "" {
		return false
	}
	for uri, cl := range r.Clients {
		if !cl.validChat() || cl.MaxPools < 0 || cl.MaxPools > 3 || cl.TokenizerDigest != "" && !model.Digest.MatchString(cl.TokenizerDigest) || !cl.validVersions() || uri == "" || uri == r.OperatorURI || !model.ID.MatchString(cl.Class) || !model.ID.MatchString(cl.Origin) || !model.ID.MatchString(cl.Model) || !validVersion(cl.Version) || cl.Prefix != "" && !model.ID.MatchString(cl.Prefix) || !slices.Contains([]string{"unified", "split", "auto"}, cl.Mode) {
			return false
		}
	}
	for id, t := range r.Backends {
		if !model.ID.MatchString(id) || !t.validChat() || !t.validAliases() || !Origin(t.URL) || !model.ID.MatchString(t.Model) || !validVersion(t.Version) || !model.ID.MatchString(t.Config) || !model.ID.MatchString(t.Pool) || !model.ID.MatchString(t.Cluster) || !model.ID.MatchString(t.Engine) || !slices.Contains([]string{"unified", "prefill", "decode"}, t.Stage) || t.Revision < 1 {
			return false
		}
	}
	return true
}

func NewPlane(cfg Regional, db store.Backend, gate Gate, transport http.RoundTripper, now func() time.Time) (*Plane, error) {
	if !cfg.valid() || db == nil || gate == nil || transport == nil || now == nil {
		return nil, model.Fail(400, "invalid-router")
	}
	return &Plane{decoding: make(chan struct{}, min(16, max(2, cfg.Slots))), cfg: cfg, db: db, gate: gate, transport: transport, now: now, scheduler: NewScheduler(), queue: admission{slots: cfg.Slots, capacity: cfg.Queue}, breakers: map[string]breaker{}}, nil
}

type watermark struct {
	Version, Generation int64
	Plan, Policy        string
	Group               string `json:",omitempty"`
}

func (s *Snapshot) mark() watermark {
	digest := s.policyDigest
	if digest == "" {
		digest = model.Hash(s.Policy)
	}
	m := watermark{Version: s.Policy.Version, Generation: s.Generation, Plan: s.Plan, Policy: digest}
	if s.Permit != nil {
		m.Group = s.Permit.Group
	}
	return m
}

func (p *Plane) Apply(ctx context.Context, s Snapshot) error {
	if s.Permit != nil {
		gate, ok := p.gate.(Checker)
		if !ok || s.Domain != p.cfg.Domain || gate.Check(ctx, s.check(p.cfg.Ingress)) != nil {
			return model.Fail(412, "invalid-permit")
		}
	}
	if err := p.stage(ctx, &s); err != nil {
		return err
	}
	return p.publish(s)
}

// ValidServingLimit excludes zero grants, which can drain but never route.
func ValidServingLimit(l model.Limit) bool {
	return model.ID.MatchString(l.Ingress) && model.ID.MatchString(l.Pool) && model.ID.MatchString(l.Class) &&
		l.RPS >= 1 && l.RPS <= 1e7 && l.InFlight >= 1 && l.InFlight <= model.MaxInt &&
		l.Retry >= 0 && l.Retry <= l.RPS && l.Burst == 0 &&
		slices.Contains([]string{"PREFILL", "DECODE", "LINK", "KV", "POLICY", "JOINT"}, l.Bottleneck)
}

func (p *Plane) validateBindings(s *Snapshot) error {
	if len(s.Bindings) == 0 || len(s.Bindings) > planner.MaxAtomicIngress || len(s.Bindings) > planner.MaxTargets && s.Until != 0 && s.Permit == nil || len(s.Nodes) > 4096 {
		return model.Fail(412, "invalid-snapshot")
	}
	seen := map[string]bool{}
	for _, b := range s.Bindings {
		l := b.Limit
		if (p.cfg.Managed || p.cfg.PlanID == "follow") && l.Ingress != p.cfg.Ingress || !ValidServingLimit(l) || seen[l.Route()] || !model.ID.MatchString(b.Model) || !model.ID.MatchString(b.Zone) || !model.ID.MatchString(b.Config) || b.Input < 1 || b.Input > 1e6 || b.Output < 1 || b.Output > 1e6 || b.Priority < 0 || b.Priority > 3 {
			return model.Fail(412, "invalid-binding")
		}
		seen[l.Route()] = true
	}
	return nil
}

func (p *Plane) stage(ctx context.Context, s *Snapshot) error {
	now := p.now().Unix()
	if v := s.Permit; v != nil && (!p.cfg.Managed && p.cfg.PlanID != "follow" || !v.Valid() || v.Plan != s.Plan || v.Trust != s.Trust || v.Until < s.Until) {
		return model.Fail(412, "invalid-permit")
	}
	if (p.cfg.Managed || p.cfg.PlanID == "follow") && s.Trust < 1 || s.Domain != p.cfg.Domain || !model.ID.MatchString(s.PlanID) || s.PlanID != p.cfg.PlanID && p.cfg.PlanID != "follow" || !model.Digest.MatchString(s.Plan) || s.Generation < 1 || s.At < 1 || s.At > now || s.Until <= now || s.Until-s.At > platform.RoutingTTL || !p.scheduler.valid(s.Policy) || s.Policy.Version < 1 {
		return model.Fail(412, "invalid-snapshot")
	}
	if err := p.validateBindings(s); err != nil {
		return err
	}
	s.policyDigest = model.Hash(s.Policy)
	mark := s.mark()
	err := store.Update(ctx, p.db, func(tx *store.Tx) error {
		key := "fence/" + s.Domain + s.PlanID
		var old watermark
		if err := tx.Read(key, &old); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		if old.Version > mark.Version || old.Generation > mark.Generation || old.Plan != "" && old.Plan != mark.Plan || old.Version == mark.Version && old.Policy != mark.Policy || old.Group != "" && old.Group != mark.Group {
			return model.Fail(412, "stale-snapshot")
		}
		if old != mark {
			tx.Put(key, mark)
		}
		return nil
	})
	return err
}

func (p *Plane) publish(s Snapshot) error {
	if s.At > p.now().Unix() || s.Until <= p.now().Unix() {
		return model.Fail(412, "stale-snapshot")
	}
	s.Nodes = slices.Clone(s.Nodes)
	s.Policy.Sites = slices.Clone(s.Policy.Sites)
	s.Bindings = slices.Clone(s.Bindings)
	if s.Permit != nil {
		permit := *s.Permit
		s.Permit = &permit
	}
	for {
		old := p.state.Load()
		if old != nil && (old.At > s.At || old.PlanID == s.PlanID && old.Generation > s.Generation || old.Policy.Version > s.Policy.Version) {
			return model.Fail(412, "stale-snapshot")
		}
		if p.state.CompareAndSwap(old, &s) {
			return nil
		}
	}
}

func (p *Plane) Ready(ctx context.Context) bool {
	s := p.state.Load()
	return s != nil && len(s.Nodes) > 0 && p.current(ctx, s)
}

func (p *Plane) current(ctx context.Context, s *Snapshot) bool {
	if s == nil || s.At > p.now().Unix() || s.Until <= p.now().Unix() {
		return false
	}
	current, err := store.Get[watermark](ctx, p.db, "fence/"+s.Domain+s.PlanID)
	return err == nil && current == s.mark() && p.state.Load() == s
}

func (p *Plane) recordHealth(path Path, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, id := range []string{path.Target, path.Decode} {
		if id == "" {
			continue
		}
		if ok {
			// An older in-flight completion cannot close a newly opened circuit.
			if p.breakers[id].OpenUntil <= p.now().Unix() {
				delete(p.breakers, id)
			}
			continue
		}
		b := p.breakers[id]
		b.Failures++
		if b.Failures >= 3 || p.cfg.ReadinessTimeoutMS > 0 {
			b.OpenUntil = p.now().Unix() + 30
		}
		p.breakers[id] = b
	}
}
func (p *Plane) bindings(s *Snapshot, client Client, q Query) (map[string]Binding, int64) {
	var priority int64
	matches := make(map[string]Binding)
	for _, b := range s.Bindings {
		if b.Limit.Ingress == p.cfg.Ingress && b.Limit.Class == client.Class && b.Model == q.Model && q.Input <= b.Input && q.Output <= b.Output {
			matches[b.Limit.Pool] = b
			priority = b.Priority
		}
	}
	return matches, priority
}
func (p *Plane) candidates(s *Snapshot, client Client, q Query, now int64) ([]Node, int64) {
	p.mu.Lock()
	breakers := maps.Clone(p.breakers)
	p.mu.Unlock()
	return p.eligible(s, client, q, now, breakers)
}

func (p *Plane) eligible(s *Snapshot, client Client, q Query, now int64, breakers map[string]breaker) ([]Node, int64) {
	matches, priority := p.bindings(s, client, q)
	var nodes []Node
	for _, n := range s.Nodes {
		ep, ok := p.cfg.Backends[n.ID]
		if !ok || !client.compatible(ep, q) || client.TokenizerDigest != "" && client.TokenizerDigest != n.TokenizerDigest || ep.Revision != n.Revision && (!ep.FollowRevision || n.Revision < ep.Revision) || ep.Cluster != n.Cluster || ep.Model != n.Model || ep.Version != n.Version || ep.Engine != n.Engine || ep.Stage != n.Stage || ep.Pool != n.Pool || breakers[n.ID].OpenUntil > now {
			continue
		}
		b, ok := matches[n.Pool]
		if !ok || ep.Config != b.Config || b.Zone != n.Zone || n.Model != client.Model || n.Version != client.Version && !slices.Contains(client.Versions, n.Version) {
			continue
		}
		nodes = append(nodes, n)
	}
	return nodes, priority
}

type Trace struct {
	TerminalMS                                                  int64  `json:",omitempty"`
	InputTokens, OutputLimit                                    int64  `json:",omitempty"`
	Protocol                                                    string `json:",omitempty"`
	DeclinedPools                                               string `json:",omitempty"`
	TokenizerDigest                                             string `json:",omitempty"`
	Model, ModelVersion                                         string `json:",omitempty"`
	Revision, DecodeRevision                                    int64  `json:",omitempty"`
	At, Version, WaitMS, ElapsedMS                              int64
	RequestID, Plan, Pool, Class, Target, Decode, State, Reason string
}
type record struct {
	Hash  string
	Trace Trace
}

func (v record) replay(hash string) (*Trace, error) {
	if v.Hash != hash {
		return nil, model.Fail(409, "idempotency-conflict")
	}
	return &v.Trace, nil
}

func (p *Plane) prior(ctx context.Context, id, hash string) (*Trace, error) {
	v, err := store.Get[record](ctx, p.db, "request/"+p.cfg.Domain+id)
	if errors.Is(err, store.Missing) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return v.replay(hash)
}

func (p *Plane) claim(ctx context.Context, s *Snapshot, v record) (*Trace, error) {
	var previous *Trace
	err := store.Update(ctx, p.db, func(tx *store.Tx) error {
		previous = nil
		key := "request/" + s.Domain + v.Trace.RequestID
		var old record
		if err := tx.Read(key, &old); err == nil {
			previous, err = old.replay(v.Hash)
			return err
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		var mark watermark
		if err := tx.Read("fence/"+s.Domain+s.PlanID, &mark); err != nil {
			return err
		}
		if mark != s.mark() || p.state.Load() != s || p.now().Unix() >= s.Until {
			return model.Fail(412, "stale-snapshot")
		}
		tx.Put(key, v)
		tx.Put(traceKey(s.Domain, v.Trace), v.Trace)
		return nil
	})
	return previous, err
}
func traceKey(domain string, t Trace) string {
	return fmt.Sprintf("trace/%s%016d/%s", domain, model.MaxInt-t.At, t.RequestID)
}
func (p *Plane) save(ctx context.Context, v record) error {
	return store.Update(ctx, p.db, func(tx *store.Tx) error {
		key := "request/" + p.cfg.Domain + v.Trace.RequestID
		var old record
		if err := tx.Read(key, &old); err != nil {
			return err
		}
		if old.Hash != v.Hash || old.Trace.State != "STARTING" {
			return model.Fail(409, "invalid-attempt")
		}
		tx.Put(key, v)
		tx.Put(traceKey(p.cfg.Domain, v.Trace), v.Trace)
		return nil
	})
}

func (p *Plane) revalidate(ctx context.Context, s *Snapshot, path Path) error {
	mark, err := store.Get[watermark](ctx, p.db, "fence/"+s.Domain+s.PlanID)
	if err != nil {
		return err
	}
	current := p.state.Load()
	now := p.now().Unix()
	if current == nil || mark != s.mark() || current.mark() != mark || now < current.At || now >= min(current.Until, s.Until) {
		return model.Fail(412, "stale-snapshot")
	}
	for _, id := range []string{path.Target, path.Decode} {
		if id == "" {
			continue
		}
		old := slices.IndexFunc(s.Nodes, func(n Node) bool { return n.ID == id })
		live := slices.IndexFunc(current.Nodes, func(n Node) bool { return n.ID == id })
		if old < 0 || live < 0 || s.Nodes[old].Until <= now || current.Nodes[live].Until <= now {
			return model.Fail(412, "expired-target")
		}
		a, b := s.Nodes[old], current.Nodes[live]
		a.Until, b.Until = 0, 0
		if a.Target != b.Target || b.KV >= current.Policy.MaxKV || b.TTFTms > current.Policy.TTFTms || b.TPOTms > current.Policy.TPOTms {
			return model.Fail(412, "target-drift")
		}
	}
	return nil
}

func (c Client) poolLimit(chat bool) int {
	if c.MaxPools > 0 {
		return c.MaxPools
	}
	if chat {
		return 1
	}
	return 3
}

// Health checks before tokenization and admission share the request's limit.
type poolAttempts [3]string

func (a *poolAttempts) include(pool string, limit int) bool {
	for i := range limit {
		if a[i] == "" || a[i] == pool {
			a[i] = pool
			return true
		}
	}
	return false
}

func (p *Plane) start(ctx context.Context, s *Snapshot, paths []Path, v *record, maxPools int, seen poolAttempts) (Path, error) {
	exhausted := map[string]bool{}
	unavailable := false
	for _, path := range paths {
		if exhausted[path.Pool] {
			continue
		}
		if !seen.include(path.Pool, maxPools) {
			unavailable = true
			continue
		}
		if p.cfg.ReadinessTimeoutMS > 0 && !p.pathReady(ctx, s, path) {
			unavailable = true
			continue
		}
		p.bindTrace(&v.Trace, s, path)
		if len(exhausted) > 0 || unavailable {
			if err := p.save(ctx, *v); err != nil {
				return Path{}, err
			}
		}
		if err := p.revalidate(ctx, s, path); err != nil {
			return Path{}, err
		}
		err := p.event(ctx, v.Trace, "START", s.Permit)
		if err == nil {
			return path, nil
		}
		var f *model.Fault
		if !errors.As(err, &f) || f.Status != 429 || !slices.Contains([]string{"rate-limit", "concurrency-limit"}, f.Code) {
			return Path{}, err
		}
		exhausted[path.Pool] = true
		if v.Trace.DeclinedPools != "" {
			v.Trace.DeclinedPools += ","
		}
		v.Trace.DeclinedPools += path.Pool
	}
	if unavailable && len(exhausted) == 0 {
		return Path{}, model.Fail(503, "no-ready-route")
	}
	return Path{}, model.Fail(429, "grant-exhausted")
}
func (p *Plane) event(ctx context.Context, t Trace, action string, permit *authority.Permit) error {
	eventCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return p.gate.Handle(eventCtx, gateway.Event{Pool: t.Pool, Class: t.Class, Plan: t.Plan, RequestID: t.RequestID, Action: action, Permit: permit})
}
