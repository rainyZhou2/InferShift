package edge

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"infershift/internal/authority"
	"infershift/internal/gateway"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/routing"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

// Train a word-level bigram model and greedily decode on CPU. Only the
// tokenizer and model are test-specific. No response table or fake RoundTripper.
type cpuLM struct {
	words               map[string]int
	counts              map[string]map[string]int
	tokens, generations atomic.Int64
	interrupt           atomic.Bool
}

func trainCPU() *cpuLM {
	m := &cpuLM{words: map[string]int{}, counts: map[string]map[string]int{}}
	for _, line := range []string{"blue sky shines", "red sun rises", "blue sea", "blue sky shines", "red sun sets", "red sun rises"} {
		prev := ""
		for _, word := range strings.Fields(line) {
			if m.words[word] == 0 {
				m.words[word] = len(m.words) + 1
			}
			if m.counts[prev] == nil {
				m.counts[prev] = map[string]int{}
			}
			m.counts[prev][word]++
			prev = word
		}
	}
	return m
}
func (m *cpuLM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var v struct {
		Model    string
		Messages []struct{ Content string }
		Max      int `json:"max_tokens"`
		Stream   bool
	}
	if r.TLS.VerifiedChains[0][0].URIs[0].String() != "spiffe://engine" || r.Header.Get("Authorization") != "" || r.Method != "POST" || json.NewDecoder(r.Body).Decode(&v) != nil || v.Model != "chat" || len(v.Messages) != 1 {
		w.WriteHeader(403)
		return
	}
	words := strings.Fields(v.Messages[0].Content)
	if len(words) == 0 {
		w.WriteHeader(400)
		return
	}
	h := w.Header()
	h.Set("X-Tokenizer-Digest", model.Hash(m.words))
	h.Set("X-Chat-Template-Digest", model.Hash("user words"))
	h.Set("X-Model-Version", "v1")
	h.Set("X-Deployment-Revision", "1")
	h.Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/tokenize":
		m.tokens.Add(1)
		var ids []int
		for _, word := range words {
			ids = append(ids, m.words[word])
		}
		json.NewEncoder(w).Encode(map[string]any{"count": len(ids), "tokens": ids})
		return
	case "/v1/chat/completions":
		m.generations.Add(1)
	default:
		w.WriteHeader(404)
		return
	}
	word := words[len(words)-1]
	var result []string
	for range v.Max {
		next, maxCount := "", 0
		for candidate, n := range m.counts[word] {
			if n > maxCount || n == maxCount && candidate < next {
				next, maxCount = candidate, n
			}
		}
		if next == "" {
			break
		}
		word = next
		result = append(result, word)
		if v.Stream {
			h.Set("Content-Type", "text/event-stream")
			if len(result) > 1 {
				next = " " + next
			}
			fmt.Fprintf(w, "data: {\"model\":\"chat\",\"choices\":[{\"index\":0,\"delta\":{\"content\":%q}}]}\n\n", next)
			http.NewResponseController(w).Flush()
			if m.interrupt.Load() {
				return
			}
		}
	}
	if v.Stream {
		io.WriteString(w, "data: {\"model\":\"chat\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
		return
	}
	fmt.Fprintf(w, `{"model":"chat","choices":[{"index":0,"message":{"role":"assistant","content":%q},"finish_reason":"stop"}]}`, strings.Join(result, " "))
}

func TestTLSChain(t *testing.T) {
	t.Run("memory", func(t *testing.T) { exerciseChain(t, func(string) store.Backend { return &testutil.Memory{} }, false) })
	t.Run("etcd", func(t *testing.T) {
		bin := os.Getenv("ETCD_BIN")
		if bin == "" {
			t.Skip("set ETCD_BIN to verify the live etcd ledger")
		}
		exerciseChain(t, testutil.LocalEtcd(t, bin), false)
	})
}
func TestAtomicTLSChain(t *testing.T) {
	var db = func(string) store.Backend { return &testutil.Memory{} }
	if bin := os.Getenv("ETCD_BIN"); bin != "" {
		db = testutil.LocalEtcd(t, bin)
	}
	exerciseChain(t, db, true)
}
func exerciseChain(t *testing.T, db func(string) store.Backend, grouped bool) {
	ctx := t.Context()
	serve, access := testutil.LocalTLS(t)
	const at int64 = 1800000000
	var now atomic.Int64
	now.Store(at)
	clock := func() time.Time { return time.Unix(now.Load(), 0) }
	v := projection(at)
	l := v.Limits[0]
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	g := &gateway.Gateway{RequireLease: true, Enabled: true, DB: db("gateway"), Issuer: "site", Audience: "gateway", Trust: 1, Keys: map[string]ed25519.PublicKey{"key": pub}, Routes: map[string]gateway.Route{l.Route(): {RequireProof: true, Scope: "chat", Config: "base", MaxRPS: 1, MaxInFlight: 1}}, Now: clock}
	gatewayURL := serve(g.Handler("spiffe://issuer", "spiffe://router", "spiffe://reconciler"))
	grants := gateway.Remote{Client: access("issuer"), URLs: map[string]string{"gateway": gatewayURL}}
	payload := authority.Payload{LeaseUntil: at + 5, RequireProof: true, ID: "grant", Scope: "chat", Issuer: "site", Audience: "gateway", Trust: 1, Epoch: 1, Seq: 1, Plan: v.Plan, Resources: model.Hash("capacity"), Commit: model.Hash("commit"), Config: "base", From: time.Unix(at-1, 0).UTC().Format(time.RFC3339), Until: time.Unix(at+50, 0).UTC().Format(time.RFC3339), Limits: v.Limits, KeyID: "key"}
	if grouped {
		payload.Atomic = model.Hash("manifest")
	}
	grant := payload.Sign(key)
	if rec, err := grants.Install(ctx, grant); err != nil || !rec.Matches(grant) {
		t.Fatal(rec, err)
	}
	cpu := trainCPU()
	digest := model.Hash(cpu.words)
	cfg := routing.Regional{Managed: true, Domain: v.Domain, PlanID: v.PlanID, Ingress: "gateway", OperatorURI: "spiffe://operator", Slots: 4, Queue: 4, Clients: map[string]routing.Client{"spiffe://anchor": {Class: "chat", Origin: "site", Version: "v1", Mode: "unified", Model: "chat", Chat: true, TokenizerDigest: digest}}, Backends: map[string]routing.Backend{"replica": {URL: serve(cpu), Cluster: "site", Model: "chat", Stage: "unified", Version: "v1", Config: "base", Pool: "pool", Engine: "custom", Revision: 1, Chat: &routing.ChatBackend{ServedModel: "chat", TemplateDigest: model.Hash("user words"), ContextTokens: 128}}}}
	p, err := routing.NewPlane(cfg, db("plane"), routing.Remote{Gateway: gatewayURL, Transport: access("router").Transport}, access("engine").Transport, clock)
	if err != nil {
		t.Fatal(err)
	}
	s := routing.Snapshot{Trust: 1, Domain: v.Domain, PlanID: v.PlanID, Plan: v.Plan, At: at, Until: at + 8, Generation: 1, Policy: routing.Policy{Version: 1, Strategy: "least-request", TTFTms: 1000, TPOTms: 20, MaxKV: 90, Sites: []routing.Site{{Cluster: "site", Zone: "zone", Cloud: "private", RTTms: 1, MicrosPerK: 1}}}, Nodes: []routing.Node{{Target: platform.Target{ID: "replica", Cluster: "site", Zone: "zone", Pool: "pool", Model: "chat", Engine: "custom", Version: "v1", Stage: "unified", TokenizerDigest: digest, GPUs: 1, MemoryMiB: 1, Ready: 1, Weight: 100, Revision: 1, Until: at + 8}, KV: 5, TTFTms: 50, TPOTms: 10}}, Bindings: []routing.Binding{{Limit: l, Model: "chat", Zone: "zone", Config: "base", Input: 64, Output: 16, Priority: 1}}}
	if err := p.Apply(ctx, s); err != nil {
		t.Fatal(err)
	}
	config := upstreamConfig()
	if grouped {
		// Account for the extra rejected request between renewal and publication.
		pkg := config.Clients["spiffe://subscriber"]
		pkg.Daily++
		config.Clients["spiffe://subscriber"] = pkg
	}
	config.Sites["gateway"] = serve(p)
	e, err := New(config, db("edge"), access("anchor").Transport, clock)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Install(v); err != nil {
		t.Fatal(err)
	}
	endpoint := serve(e)
	subscriber := access("subscriber")
	request := func(id, prompt string, stream bool, want int) string {
		t.Helper()
		raw := fmt.Sprintf(`{"model":"chat","messages":[{"role":"user","content":%q}],"max_tokens":8,"stream":%t}`, prompt, stream)
		q, err := http.NewRequestWithContext(ctx, "POST", endpoint+"/v1/chat/completions", strings.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		q.Header.Set("Content-Type", "application/json")
		q.Header.Set("Idempotency-Key", id)
		q.Header.Set("X-InferShift-Plan", v.Plan)
		res, err := subscriber.Do(q)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != want {
			t.Fatalf("%s status %d expected %d body %s error %v", id, res.StatusCode, want, body, err)
		}
		return string(body)
	}
	// A fresh route snapshot alone cannot authorize tokenization.
	request("pending", "blue", false, 503)
	if cpu.tokens.Load() != 0 {
		t.Fatal("prompt reached inactive group")
	}
	lease := authority.Lease{Ingress: "gateway", Route: l.Route(), Group: v.Group, Digest: model.Hash(grant), Until: at + 5}
	if rec, err := grants.Renew(ctx, lease); err != nil || rec.Group != v.Group {
		t.Fatal(rec, err)
	}
	if grouped {
		request("leased-only", "blue", false, 503)
		if cpu.tokens.Load() != 0 {
			t.Fatal("lease exposed the prompt before group permit")
		}
		permit := authority.Permit{Group: v.Group, Plan: v.Plan, Atomic: grant.Atomic, Resources: grant.Resources, Trust: 1, Until: at + 5}.Sign(key)
		s.Permit = &permit
		s.Until = permit.Until
		s.Generation++
		if err := p.Apply(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	if body := request("blue", "blue", false, 200); !strings.Contains(body, "sky shines") {
		t.Fatal(body)
	}
	if body := request("blue", "blue", false, 202); !strings.Contains(body, "FORWARDED") || strings.Contains(body, "sky") {
		t.Fatal(body)
	}
	request("burst", "blue", false, 429)
	if cpu.generations.Load() != 1 {
		t.Fatal("replay or burst")
	}
	now.Add(1)
	if body := request("red", "red", true, 200); !strings.Contains(body, "sun") || !strings.Contains(body, "rises") || !strings.HasSuffix(body, "data: [DONE]\n\n") {
		t.Fatal(body)
	}
	if rec, err := grants.Read(ctx, l); err != nil || rec.Accepted != 2 || rec.Completed != 2 || rec.Active != 0 {
		t.Fatal(rec, err)
	}
	now.Add(1)
	cpu.interrupt.Store(true)
	if body := request("cut", "blue", true, 200); !strings.Contains(body, "sky") || strings.Contains(body, "[DONE]") {
		t.Fatal(body)
	}
	if body := request("cut", "blue", true, 202); !strings.Contains(body, "HOLD") {
		t.Fatal(body)
	}
	if rec, err := grants.Read(ctx, l); err != nil || rec.Active != 1 || rec.Completed != 2 {
		t.Fatal(rec, err)
	}
	now.Add(1)
	request("inflight", "red", false, 429)
	calls := cpu.tokens.Load()
	now.Store(at + 5)
	request("expired", "blue", false, 503)
	if _, err := grants.Renew(ctx, lease); err == nil {
		t.Fatal("expired grant renewed")
	}
	payload.ID = "stop"
	payload.Seq++
	payload.LeaseUntil = 0
	payload.Atomic = ""
	l.RPS, l.InFlight, l.Retry = 0, 0, 0
	payload.Limits = []model.Limit{l}
	zero := payload.Sign(key)
	if rec, err := grants.Install(ctx, zero); err != nil || !rec.Matches(zero) || rec.Active != 1 {
		t.Fatal(rec, err)
	}
	if _, err := grants.Install(ctx, grant); err == nil {
		t.Fatal("old grant revived")
	}
	request("withdrawn", "red", false, 503)
	if cpu.tokens.Load() != calls || cpu.generations.Load() != 3 {
		t.Fatal("revoked requests reached CPU")
	}
	request("daily", "red", false, 429)
	now.Add(1)
	verifyReconciliation(t, access, endpoint, config.Sites["gateway"], gatewayURL, grants, l, now.Load(), int(config.Clients["spiffe://subscriber"].Daily))
}

// Exercise three separate identities. The terminal workload and empty KV
// observations are derived from the bounded, synchronous CPU handler in this test.
func verifyReconciliation(t *testing.T, access func(string) *http.Client, edgeURL, planeURL, gateURL string, grants gateway.Remote, l model.Limit, at int64, daily int) {
	t.Helper()
	subscriber, operator, reconciler := access("subscriber"), access("operator"), access("reconciler")
	api := func(c *http.Client, path string, body any, status int, out any) {
		t.Helper()
		method := "GET"
		var reader io.Reader
		if body != nil {
			method = "POST"
			reader = strings.NewReader(string(model.Canonical(body)))
		}
		r, err := http.NewRequestWithContext(t.Context(), method, path, reader)
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Content-Type", "application/json")
		res, err := c.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != status || out != nil && json.Unmarshal(raw, out) != nil {
			t.Fatalf("%s status %d expected %d body %s err %v", path, res.StatusCode, status, raw, err)
		}
	}
	var claim struct{ RegionalID, Status string }
	api(subscriber, edgeURL+"/v1/requests/cut", nil, 200, &claim)
	var usage struct{ Used int }
	api(subscriber, edgeURL+"/v1/subscription", nil, 200, &usage)
	if claim.Status != "HOLD" || usage.Used != daily {
		t.Fatal(claim, usage)
	}
	var tickets gateway.Pending
	api(reconciler, gateURL+"/internal/pending", map[string]string{"Route": l.Route()}, 200, &tickets)
	if len(tickets.Tickets) != 1 || tickets.Tickets[0] != claim.RegionalID || tickets.Active != 1 {
		t.Fatal(tickets)
	}
	var page struct{ Rows []routing.Trace }
	path := planeURL + "/v1/routing/resolutions"
	api(subscriber, path, nil, 403, nil)
	api(operator, path, nil, 200, &page)
	if len(page.Rows) != 1 || page.Rows[0].RequestID != claim.RegionalID || page.Rows[0].State != "HOLD" {
		t.Fatal(page)
	}
	review := routing.Review{RequestID: claim.RegionalID, TraceDigest: model.Hash(page.Rows[0]), Engine: model.Hash(tickets.Tickets), KV: model.Hash("no-cache"), Outcome: "TERMINATED"}
	api(operator, path, review, 409, nil)
	proof := gateway.DrainProof{Route: l.Route(), Plan: tickets.Plan, GrantID: tickets.GrantID, SourceDigest: model.Hash(review), Watermark: at, Terminal: tickets.Tickets, KV: 1}
	api(reconciler, gateURL+"/internal/drain", proof, 409, nil)
	proof.KV = 0
	api(operator, gateURL+"/internal/drain", proof, 403, nil)
	api(reconciler, gateURL+"/internal/drain", proof, 204, nil)
	var resolution routing.Resolution
	api(operator, path, review, 200, &resolution)
	if resolution.Proof.Outcome != "RECONCILED" || resolution.Proof.Drain != model.Hash(proof) || resolution.Review != review {
		t.Fatal(resolution)
	}
	api(operator, path, review, 200, &resolution)
	api(operator, path, nil, 200, &page)
	if len(page.Rows) != 0 {
		t.Fatal("review remains pending")
	}
	if rec, err := grants.Read(t.Context(), l); err != nil || !rec.Drained || rec.Active != 0 || rec.Accepted != 3 || rec.Completed != 2 || rec.Settled != 1 {
		t.Fatal(rec, err)
	}
}
