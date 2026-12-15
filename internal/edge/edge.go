// Package edge distributes only explicitly diverted traffic between managed regional routers.
package edge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/routing"
	"infershift/internal/store"
	"infershift/internal/transport"
)

type Package struct {
	KeyDigest  string `json:",omitempty"`
	ID         string
	RPS, Daily int64
}
type Config struct {
	Domain, Class, Anchor, Control, AuditURI string
	Sites                                    map[string]string
	Clients                                  map[string]Package
	Slots                                    int
}
type Edge struct {
	cfg                           Config
	db                            store.Backend
	proxy                         http.RoundTripper
	now                           func() time.Time
	live                          atomic.Pointer[steering]
	slots                         chan struct{}
	forwarded, failed, unrecorded atomic.Uint64
}

type steering struct {
	control.Distribution
	ranges []weightRange
	outage string
}

type weightRange struct {
	end     int64
	ingress string
}

// Keep the original class-specific order so reinstallation cannot remap
// session keys when an ingress owns multiple disjoint ranges.
func (v *steering) destination(seed uint64) string {
	bucket := int64(seed % uint64(v.ranges[len(v.ranges)-1].end))
	i := sort.Search(len(v.ranges), func(i int) bool { return v.ranges[i].end > bucket })
	return v.ranges[i].ingress
}

func Origin(s string) bool {
	u, err := url.Parse(s)
	return err == nil && u.Hostname() != "" && s == "https://"+u.Host
}
func New(c Config, db store.Backend, proxy http.RoundTripper, now func() time.Time) (*Edge, error) {
	d := strings.Split(c.Domain, "/")
	bad := errors.New("invalid upstream configuration")
	if len(d) != 3 || d[2] != "" || !model.ID.MatchString(d[0]) || !model.ID.MatchString(d[1]) || !model.ID.MatchString(c.Class) || !Origin(c.Control) || c.Sites[c.Anchor] == "" || c.AuditURI == "" || c.Slots < 1 || c.Slots > 4096 || db == nil || proxy == nil || now == nil || len(c.Clients) == 0 {
		return nil, bad
	}
	origins := map[string]bool{c.Control: true}
	for ingress, site := range c.Sites {
		if !Origin(site) || !model.ID.MatchString(ingress) || origins[site] {
			return nil, bad
		}
		origins[site] = true
	}
	ids := map[string]bool{}
	for subject, tier := range c.Clients {
		if (tier.KeyDigest != "" && !model.Digest.MatchString(tier.KeyDigest)) || !strings.HasPrefix(subject, "spiffe://") || subject == c.AuditURI || !model.ID.MatchString(tier.ID) || ids[tier.ID] || tier.RPS < 1 || tier.RPS > 1e7 || tier.Daily < 1 || tier.Daily > model.MaxInt {
			return nil, bad
		}
		ids[tier.ID] = true
	}
	return &Edge{cfg: c, db: db, proxy: proxy, now: now, slots: make(chan struct{}, c.Slots)}, nil
}
func (e *Edge) Install(v control.Distribution) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return e.install(ctx, v)
}
func (e *Edge) install(ctx context.Context, v control.Distribution) error {
	now := e.now().Unix()
	invalid := errors.New("unusable group")
	if !model.ID.MatchString(v.PlanID) || v.Domain != e.cfg.Domain || !model.Digest.MatchString(v.Plan) || !model.Digest.MatchString(v.Group) || v.At < 1 || v.At > now || v.Until <= now+1 || v.Until-v.At > control.PathTTL || len(v.Limits) > planner.MaxAtomicTargets {
		return invalid
	}
	anchor := false
	var total int64
	var ranges []weightRange
	counts := map[string]int{}
	seen := map[string]bool{}
	remaining := v.Unavailable
	for _, l := range v.Limits {
		if e.cfg.Sites[l.Ingress] == "" || !routing.ValidServingLimit(l) || seen[l.Route()] {
			return invalid
		}
		seen[l.Route()] = true
		anchor = anchor || l.Ingress == e.cfg.Anchor
		counts[l.Ingress]++
		if counts[l.Ingress] > planner.MaxAtomicIngress {
			return invalid
		}
		if len(remaining) > 0 && remaining[0] == l.Route() {
			remaining = remaining[1:]
			continue
		}
		if l.Class == e.cfg.Class {
			total += l.RPS
			ranges = append(ranges, weightRange{total, l.Ingress})
		}
	}
	if !anchor || len(remaining) != 0 || total == 0 && len(v.Unavailable) == 0 {
		return invalid
	}
	v.Limits = slices.Clone(v.Limits)
	v.Unavailable = slices.Clone(v.Unavailable)
	v.Until-- // Leave one second for the deployment's clock error budget.
	next := &steering{Distribution: v, ranges: ranges}
	if len(v.Unavailable) > 0 {
		next.outage = model.Hash(v.Unavailable)
	}
	if err := e.advance(ctx, next); err != nil {
		return err
	}
	if total == 0 {
		e.live.Store(nil)
		return invalid
	}
	for {
		prev := e.live.Load()
		if prev != nil && (prev.At > v.At || prev.At == v.At && (prev.Plan != v.Plan || prev.Group != v.Group || prev.Until > v.Until)) {
			return invalid
		}
		if e.live.CompareAndSwap(prev, next) {
			return nil
		}
	}
}
func (e *Edge) active() *steering {
	v := e.live.Load()
	if v == nil || v.At > e.now().Unix() || v.Until <= e.now().Unix() {
		return nil
	}
	return v
}
func (e *Edge) Refresh(ctx context.Context, api http.RoundTripper, token string) (err error) {
	defer func() {
		if err != nil {
			e.live.Store(nil)
		}
	}()
	if token == "" {
		return errors.New("no control credential")
	}
	q, err := http.NewRequestWithContext(ctx, "GET", e.cfg.Control+"/v1/upstream/"+e.cfg.Anchor, nil)
	if err != nil {
		return err
	}
	q.Header.Set("Authorization", "Bearer "+token)
	r, err := api.RoundTrip(q)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		if slices.Contains([]int{403, 404, 409, 412, 422}, r.StatusCode) {
			if err := e.withdraw(ctx); err != nil {
				return err
			}
		}
		return errors.New("projection unavailable")
	}
	const maxProjectionBytes = 2 << 20
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxProjectionBytes+1))
	var view control.Distribution
	if err != nil || len(raw) > maxProjectionBytes || model.Decode(raw, &view) != nil {
		return model.ErrJSON
	}
	return e.install(ctx, view)
}
func (e *Edge) Poll(ctx context.Context, api http.RoundTripper, token func() string) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		job, done := context.WithTimeout(ctx, 1500*time.Millisecond)
		if err := e.Refresh(job, api, token()); err != nil {
			e.live.Store(nil)
		}
		done()
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

type receipt struct {
	Plan, Ingress, Hash, Status string
	At                          int64
	HTTP                        int
}
type usage struct{ Second, Count, Day, Used int64 }

func (e *Edge) reserve(ctx context.Context, key string, tier Package, attempt receipt, projection *steering) (receipt, bool, error) {
	var prior receipt
	var duplicate bool
	err := store.Update(ctx, e.db, func(tx *store.Tx) error {
		prior = receipt{}
		duplicate = false
		if err := tx.Read(key, &prior); err == nil {
			if attempt.Hash != prior.Hash {
				return model.Fail(409, "changed-request")
			}
			duplicate = true
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		var fence steeringFence
		if err := tx.Read(e.fenceKey(), &fence); err != nil {
			return err
		}
		if !fence.allows(projection, e.now().Unix()) {
			return model.Fail(503, "changed-group")
		}
		k := "usage/" + e.cfg.Domain + tier.ID
		var u usage
		if err := tx.Read(k, &u); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		now := e.now().Unix()
		if now < u.Second {
			return model.Fail(503, "clock-regressed")
		}
		if now != u.Second {
			u.Second = now
			u.Count = 0
		}
		if now/86400 != u.Day {
			u.Day = now / 86400
			u.Used = 0
		}
		if u.Count >= tier.RPS || u.Used >= tier.Daily {
			return model.Fail(429, "subscription-limit")
		}
		u.Count++
		u.Used++
		tx.Put(k, u)
		tx.Put(key, attempt)
		return nil
	})
	return prior, duplicate, err
}

var session = regexp.MustCompile("^[A-Za-z0-9_.-]{1,128}$")

func report(w http.ResponseWriter, status int, key string, v receipt) {
	w.Header().Set("Cache-Control", "no-store")
	transport.JSON(w, status, map[string]any{"RegionalID": model.Hash(key)[7:55], "Plan": v.Plan, "Ingress": v.Ingress, "At": v.At, "HTTP": v.HTTP, "Status": v.Status})
}

func (e *Edge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id := r.Header.Get("Idempotency-Key")
	fail := func(code int, reason string) { transport.Error(w, id, model.Fail(code, reason)) }
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 || len(r.TLS.VerifiedChains[0][0].URIs) != 1 {
		fail(401, "unauthorized")
		return
	}
	who := r.TLS.VerifiedChains[0][0].URIs[0].String()
	if who == e.cfg.AuditURI && r.Method == "GET" && r.URL.Path == "/v1/upstream/status" {
		transport.JSON(w, 200, map[string]any{"Projection": e.confirmed(r.Context()), "Forwarded": e.forwarded.Load(), "Unconfirmed": e.failed.Load(), "ReceiptErrors": e.unrecorded.Load()})
		return
	}
	tier, ok := e.cfg.Clients[who]
	if !ok {
		fail(403, "forbidden")
		return
	}
	if tier.KeyDigest != "" {
		raw, have := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		hash := sha256.Sum256([]byte(raw))
		if !have || len(r.Header.Values("Authorization")) != 1 || len(raw) < 32 || len(raw) > 512 || subtle.ConstantTimeCompare([]byte(tier.KeyDigest), []byte("sha256:"+hex.EncodeToString(hash[:]))) != 1 {
			fail(401, "invalid-key")
			return
		}
	}
	prefix := "requests/" + e.cfg.Domain + tier.ID + "/"
	if ref, ok := strings.CutPrefix(r.URL.Path, "/v1/requests/"); ok && r.Method == "GET" && r.URL.RawQuery == "" && model.ID.MatchString(ref) {
		ctx, done := context.WithTimeout(r.Context(), 2*time.Second)
		defer done()
		v, err := store.Get[receipt](ctx, e.db, prefix+ref)
		if err != nil {
			transport.Error(w, ref, err)
			return
		}
		report(w, 200, prefix+ref, v)
		return
	}
	if r.Method == "GET" && r.URL.Path == "/v1/subscription" && r.URL.RawQuery == "" {
		ctx, done := context.WithTimeout(r.Context(), 2*time.Second)
		defer done()
		u, err := store.Get[usage](ctx, e.db, "usage/"+e.cfg.Domain+tier.ID)
		now := e.now().Unix()
		if (err != nil && !errors.Is(err, store.Missing)) || now < u.Second {
			fail(503, "usage-unavailable")
			return
		}
		if u.Day != now/86400 {
			u.Used = 0
		}
		w.Header().Set("Cache-Control", "no-store")
		transport.JSON(w, 200, map[string]any{"ID": tier.ID, "Daily": tier.Daily, "RPS": tier.RPS, "Used": u.Used, "Day": now / 86400})
		return
	}
	if r.Method != "POST" || !slices.Contains([]string{"/v1/completions", "/v1/text/completions", "/v1/chat/completions"}, r.URL.Path) || r.URL.RawQuery != "" {
		fail(404, "unknown-endpoint")
		return
	}
	sid := r.Header.Get("X-InferShift-Session")
	mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || len(r.Header.Values("Content-Type")) != 1 || mt != "application/json" || !model.ID.MatchString(id) || len(r.Header.Values("Idempotency-Key")) != 1 || len(r.Header.Values("X-InferShift-Session")) > 1 || len(r.Header.Values("X-InferShift-Session")) == 1 && !session.MatchString(sid) {
		fail(400, "invalid-envelope")
		return
	}
	select {
	case e.slots <- struct{}{}:
		defer func() { <-e.slots }()
	default:
		fail(429, "busy")
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil || !json.Valid(raw) {
		fail(400, "invalid-body")
		return
	}
	v := e.active()
	if v == nil {
		fail(503, "no-active-group")
		return
	}
	if plans := r.Header.Values("X-InferShift-Plan"); len(plans) > 1 || len(plans) == 1 && !model.Digest.MatchString(plans[0]) {
		fail(400, "invalid-plan")
		return
	} else if len(plans) == 1 && plans[0] != v.Plan {
		fail(412, "plan-mismatch")
		return
	}
	selector := id
	if sid != "" {
		selector = sid
	}
	seed := sha256.Sum256([]byte(tier.ID + "/" + selector))
	dest := v.destination(binary.BigEndian.Uint64(seed[:]))
	ctx, cancel := context.WithTimeout(r.Context(), 125*time.Second)
	defer cancel()
	key := prefix + id
	entry := receipt{Plan: v.Plan, Ingress: dest, Hash: model.Hash([]any{who, e.cfg.Class, r.URL.Path, sid, sha256.Sum256(raw)}), Status: "PENDING", At: e.now().Unix()}
	claim, stop := context.WithTimeout(ctx, 2*time.Second)
	prior, duplicate, err := e.reserve(claim, key, tier, entry, v)
	stop()
	if err != nil {
		transport.Error(w, id, err)
		return
	}
	if duplicate {
		if plan := r.Header.Get("X-InferShift-Plan"); plan != "" && plan != prior.Plan {
			fail(412, "plan-mismatch")
			return
		}
		report(w, 202, key, prior)
		return
	}
	committed := false
	defer func() {
		if !committed {
			e.failed.Add(1)
			if !e.save(ctx, key, entry) {
				e.unrecorded.Add(1)
			}
		}
	}()
	if current := e.confirmed(ctx); current == nil || current.Plan != v.Plan || current.Group != v.Group || !slices.Equal(current.Unavailable, v.Unavailable) || v.Until <= e.now().Unix() {
		entry.Status = "NOT_SENT"
		fail(503, "changed-group")
		return
	}
	// A consumed business request must never be automatically retried by net/http.
	q, err := http.NewRequestWithContext(ctx, "POST", e.cfg.Sites[dest]+r.URL.Path, io.NopCloser(bytes.NewReader(raw)))
	if err != nil {
		entry.Status = "NOT_SENT"
		fail(503, "invalid-target")
		return
	}
	q.ContentLength = int64(len(raw))
	q.Header.Set("Content-Type", "application/json")
	q.Header.Set("Idempotency-Key", model.Hash(key)[7:55])
	q.Header.Set("X-InferShift-Plan", v.Plan)
	if sid != "" {
		q.Header.Set("X-InferShift-Session", model.Hash([]string{tier.ID, sid})[7:])
	}
	entry.Status = "HOLD"
	resp, err := e.proxy.RoundTrip(q)
	if err != nil {
		fail(502, "unconfirmed")
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 600 || resp.StatusCode >= 300 && resp.StatusCode < 400 {
		fail(502, "unexpected-status")
		return
	}
	entry.HTTP = resp.StatusCode
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	payload, started, err := relay(w, resp)
	if err != nil {
		if !started {
			fail(502, "invalid-regional-response")
		}
		return
	}
	if resp.StatusCode < 500 {
		entry.Status = "FORWARDED"
	}
	committed = true
	if !e.save(ctx, key, entry) {
		e.failed.Add(1)
		e.unrecorded.Add(1)
		if !started {
			fail(502, "receipt-unconfirmed")
		}
		return
	}
	if entry.Status == "FORWARDED" {
		e.forwarded.Add(1)
	} else {
		e.failed.Add(1)
	}
	if !started {
		if w.Header().Get("Content-Type") == "" {
			w.Header().Set("Content-Type", "application/json")
		}
		w.WriteHeader(resp.StatusCode)
	}
	_, _ = w.Write(payload)
}

func (e *Edge) save(ctx context.Context, key string, entry receipt) bool {
	update, done := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer done()
	return store.Update(update, e.db, func(tx *store.Tx) error {
		var old receipt
		if err := tx.Read(key, &old); err != nil {
			return err
		}
		if old.Status != "PENDING" || old.Hash != entry.Hash || old.Plan != entry.Plan || old.Ingress != entry.Ingress {
			return store.Conflict
		}
		tx.Put(key, entry)
		return nil
	}) == nil
}

func (e *Edge) Ready() bool { return e.confirmed(context.Background()) != nil }
