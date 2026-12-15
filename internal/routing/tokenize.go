package routing

import (
	"bytes"
	"context"
	"encoding/json"
	"infershift/internal/model"
	"infershift/internal/transport"
	"io"
	"net/http"
	"time"
)

type textRequest struct {
	Model     string `json:"model"`
	Prompt    string `json:"prompt"`
	MaxTokens int64  `json:"max_tokens"`
	Stream    bool   `json:"stream"`
}

func (p *Plane) tokenize(ctx context.Context, w http.ResponseWriter, r *http.Request, id, subject string) (Completion, string, *Trace, error) {
	var text textRequest
	var out Completion
	if err := transport.Body(w, r, &text); err != nil {
		return out, "", nil, err
	}
	c := p.cfg.Clients[subject]
	if text.Prompt == "" || len(text.Prompt) > 262144 || text.Model != c.Model || text.MaxTokens < 1 || text.MaxTokens > 1e6 || !model.Digest.MatchString(c.TokenizerDigest) {
		return out, "", nil, model.Fail(400, "invalid-text-request")
	}
	hash := requestHash(r, "text", subject, text, c.TokenizerDigest)
	prev, err := p.prior(ctx, id, hash)
	if err != nil || prev != nil {
		return out, hash, prev, err
	}
	state, path, err := p.tokenizationPath(ctx, r, id, subject, c, text.MaxTokens, &out.probed)
	if err != nil {
		return out, hash, nil, err
	}
	target := p.boundBackend(state, path.Target)
	stage, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	raw := model.Canonical(map[string]string{"model": c.Model, "prompt": text.Prompt})
	resp, err := p.call(stage, target.URL+"/tokenize", id, "", "", raw)
	if err != nil {
		return out, hash, nil, model.Fail(503, "tokenizer-unavailable")
	}
	defer resp.Body.Close()
	tokens, err := readTokens(resp, c.TokenizerDigest)
	if err != nil {
		return out, hash, nil, err
	}
	out.Model, out.Prompt, out.MaxTokens, out.Stream = text.Model, tokens, text.MaxTokens, text.Stream
	return out, hash, nil, nil
}

func (p *Plane) tokenizationPath(ctx context.Context, r *http.Request, id, subject string, c Client, output int64, seen *poolAttempts) (*Snapshot, Path, error) {
	state, now := p.state.Load(), p.now().Unix()
	missing := model.Fail(503, "tokenizer-unavailable")
	if state == nil || state.At > now || now >= state.Until {
		return nil, Path{}, missing
	}
	if err := checkPlan(r, state.Plan); err != nil {
		return nil, Path{}, err
	}
	q := Query{RequestID: id, Model: c.Model, Version: c.Version, Origin: c.Origin, Mode: c.Mode, Prefix: c.Prefix, Input: 1, Output: output}
	nodes, priority := p.candidates(state, c, q, now)
	q.Priority = priority
	paths := p.selectPaths(state.Policy, q, nodes, c, now, p.session(r, subject))
	limit := c.poolLimit(r.URL.Path == chatEndpoint)
	for _, path := range paths {
		if p.cfg.ReadinessTimeoutMS > 0 && (!seen.include(path.Pool, limit) || !p.pathReady(ctx, state, path)) {
			continue
		}
		if err := p.verifiedPath(ctx, state, path); err != nil {
			return nil, Path{}, err
		}
		return state, path, nil
	}
	return nil, Path{}, missing
}

func readTokens(resp *http.Response, digest string) ([]int64, error) {
	var reply struct {
		Count  int64           `json:"count"`
		Tokens json.RawMessage `json:"tokens"`
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20+1))
	var ids []int64
	if err != nil || len(body) > 4<<20 || len(resp.Header.Values("X-Tokenizer-Digest")) != 1 || resp.Header.Get("X-Tokenizer-Digest") != digest || !wireJSON(body, false) || json.Unmarshal(body, &reply) != nil || bytes.Contains(reply.Tokens, []byte("null")) || json.Unmarshal(reply.Tokens, &ids) != nil || reply.Count != int64(len(ids)) || reply.Count < 1 || reply.Count > 1e6 {
		return nil, model.Fail(502, "tokenizer-mismatch")
	}
	for _, t := range ids {
		if t < 0 || t > 1<<31-1 {
			return nil, model.Fail(502, "invalid-token")
		}
	}
	return ids, nil
}
