package routing

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"infershift/internal/model"
	"infershift/internal/store"
	"infershift/internal/transport"
)

type Completion struct {
	chat      *chatDispatch
	probed    poolAttempts
	Model     string  `json:"model"`
	Prompt    []int64 `json:"prompt"`
	MaxTokens int64   `json:"max_tokens"`
	Stream    bool    `json:"stream"`
}

func (p *Plane) decode(ctx context.Context, w http.ResponseWriter, r *http.Request, id, subject string) (Completion, string, *Trace, error) {
	var body Completion
	select {
	case p.decoding <- struct{}{}:
		defer func() { <-p.decoding }()
	default:
		return body, "", nil, model.Fail(429, "decode-busy")
	}
	if r.URL.Path == chatEndpoint {
		return p.prepareChat(ctx, w, r, id, subject)
	}
	if r.URL.Path == "/v1/text/completions" {
		return p.tokenize(ctx, w, r, id, subject)
	}
	if err := transport.Body(w, r, &body); err != nil {
		return body, "", nil, err
	}
	hash := requestHash(r, subject, body)
	prev, err := p.prior(ctx, id, hash)
	return body, hash, prev, err
}

func (p *Plane) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id := r.Header.Get("Idempotency-Key")
	fail := func(err error) { p.counters.rejected.Add(1); transport.Error(w, id, err) }
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 || len(r.TLS.VerifiedChains[0][0].URIs) != 1 {
		fail(model.Fail(401, "unauthorized"))
		return
	}
	subject := r.TLS.VerifiedChains[0][0].URIs[0].String()
	ctx, cancel := context.WithTimeout(r.Context(), 120*time.Second)
	defer cancel()
	if subject == p.cfg.OperatorURI && r.URL.Path == "/v1/routing/resolutions" {
		p.reviews(ctx, w, r)
		return
	}
	if subject == p.cfg.OperatorURI && r.URL.Path == "/v1/routing/traces" && r.Method == "GET" {
		rows, err := p.history(ctx)
		if err != nil {
			fail(err)
			return
		}
		transport.JSON(w, 200, rows)
		return
	}
	client, ok := p.cfg.Clients[subject]
	if !ok {
		fail(model.Fail(403, "forbidden"))
		return
	}
	if r.Method != "POST" || r.URL.Path != "/v1/completions" && r.URL.Path != "/v1/text/completions" && r.URL.Path != chatEndpoint || r.URL.RawQuery != "" {
		fail(model.Fail(404, "not-found"))
		return
	}
	if !model.ID.MatchString(id) || len(r.Header.Values("Idempotency-Key")) != 1 {
		fail(model.Fail(400, "invalid-key"))
		return
	}
	if err := validateIntent(r, client); err != nil {
		fail(err)
		return
	}
	start := p.now()
	body, hash, prev, err := p.decode(ctx, w, r, id, subject)
	if err != nil {
		fail(err)
		return
	}
	if prev != nil {
		if err := checkPlan(r, prev.Plan); err != nil {
			fail(err)
			return
		}
		transport.JSON(w, 202, prev)
		return
	}
	q := Query{RequestID: id, Model: body.Model, Version: client.Version, Origin: client.Origin, Prefix: client.Prefix, Mode: client.Mode, Input: int64(len(body.Prompt)), Output: body.MaxTokens}
	maxPools := client.poolLimit(body.chat != nil)
	if body.chat != nil {
		q.Input = body.chat.input
	}
	if q.Model != client.Model || !q.valid() {
		fail(model.Fail(400, "invalid-completion"))
		return
	}
	for _, token := range body.Prompt {
		if token < 0 || token > 1<<31-1 {
			fail(model.Fail(400, "invalid-token"))
			return
		}
	}
	state := p.state.Load()
	if state == nil || state.At > start.Unix() || state.Until <= start.Unix() {
		fail(model.Fail(503, "snapshot-unavailable"))
		return
	}
	if err := checkPlan(r, state.Plan); err != nil {
		fail(err)
		return
	}
	matches, priority := p.bindings(state, client, q)
	if len(matches) == 0 {
		fail(model.Fail(503, "no-eligible-route"))
		return
	}
	if err := p.queue.enter(ctx, subject, priority, state.Policy.QueueMS); err != nil {
		fail(err)
		return
	}
	defer p.queue.leave()
	now := p.now()
	state = p.state.Load()
	if state == nil || state.At > now.Unix() || state.Until <= now.Unix() {
		fail(model.Fail(503, "snapshot-unavailable"))
		return
	}
	if err := checkPlan(r, state.Plan); err != nil {
		fail(err)
		return
	}
	nodes, priority := p.candidates(state, client, q, now.Unix())
	q.Priority = priority
	policy := state.Policy
	wait := max(0, now.Sub(start).Milliseconds())
	p.counters.waitMS.Add(wait)
	policy.TTFTms -= wait
	paths := p.selectPaths(policy, q, nodes, client, now.Unix(), p.session(r, subject))
	if body.chat != nil {
		paths = body.chat.permitted(p, state, paths, maxPools)
	}
	if len(paths) == 0 {
		fail(model.Fail(503, "no-eligible-route"))
		return
	}
	first := paths[0]
	v := record{Hash: hash, Trace: Trace{At: start.Unix(), WaitMS: wait, Version: state.Policy.Version, Plan: state.Plan, Class: client.Class, Pool: first.Pool, Target: first.Target, Decode: first.Decode, RequestID: id, State: "STARTING"}}
	if body.chat != nil {
		v.Trace.InputTokens, v.Trace.OutputLimit, v.Trace.Protocol = q.Input, q.Output, "chat"
	}
	p.bindTrace(&v.Trace, state, first)
	prev, err = p.claim(ctx, state, v)
	if err != nil {
		fail(err)
		return
	}
	if prev != nil {
		if err := checkPlan(r, prev.Plan); err != nil {
			fail(err)
			return
		}
		transport.JSON(w, 202, prev)
		return
	}
	path, err := p.start(ctx, state, paths, &v, maxPools, body.probed)
	v.Trace.State = "HOLD"
	var response []byte
	var started bool
	if err != nil {
		var fault *model.Fault
		if errors.As(err, &fault) && (fault.Code == "grant-exhausted" || fault.Code == "no-ready-route") {
			v.Trace.State = "REJECTED"
			v.Trace.Reason = fault.Code
		} else {
			v.Trace.Reason = "admission-unconfirmed"
			err = model.Fail(502, v.Trace.Reason)
		}
	} else {
		response, started, err = p.forward(ctx, w, state, path, body, v.Trace)
		// This clock only marks the end of the router interaction. The
		// engine's independent terminal and KV evidence is still required.
		v.Trace.TerminalMS = p.now().UnixMilli()
		p.recordHealth(path, err == nil)
		if err == nil {
			if err = p.event(context.WithoutCancel(ctx), v.Trace, "FINISH", nil); err == nil {
				v.Trace.State = "FINISHED"
			} else {
				v.Trace.Reason = "release-unconfirmed"
				err = model.Fail(502, v.Trace.Reason)
			}
		} else {
			v.Trace.Reason = "engine-unconfirmed"
			err = model.Fail(502, v.Trace.Reason)
		}
	}
	if v.Trace.State == "HOLD" {
		p.counters.held.Add(1)
	}
	if v.Trace.State == "FINISHED" {
		p.counters.finished.Add(1)
	}
	v.Trace.ElapsedMS = max(0, p.now().Sub(start).Milliseconds())
	commit, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	if saveErr := p.save(commit, v); saveErr != nil {
		err = model.Fail(502, "receipt-unconfirmed")
	}
	if err != nil {
		if !started {
			fail(err)
		}
		return
	}
	if body.Stream {
		if !started {
			streamHeaders(w)
		}
		if len(response) > 0 {
			if _, err := w.Write(response); err != nil {
				return
			}
		}
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(response)
}

func (p *Plane) history(ctx context.Context) ([]Trace, error) {
	keys, err := p.db.Scan(ctx, "trace/"+p.cfg.Domain, "", 100)
	if err != nil {
		return nil, err
	}
	traces, err := store.Many[Trace](ctx, p.db, "", keys)
	if err != nil {
		return nil, err
	}
	out := make([]Trace, 0, len(keys))
	for _, key := range keys {
		if v, ok := traces[key]; ok {
			out = append(out, v)
		}
	}
	return out, nil
}

func (p *Plane) call(ctx context.Context, url, id, decode, handle string, body []byte) (*http.Response, error) {
	return p.callBound(ctx, url, id, decode, handle, body, nil)
}

func (p *Plane) callBound(ctx context.Context, url, id, decode, handle string, body []byte, admitted *Trace) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	// The transport must not replay a generation on a recycled connection.
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-ID", id)
	if admitted != nil && admitted.Decode == "" {
		limit := model.Limit{Ingress: p.cfg.Ingress, Pool: admitted.Pool, Class: admitted.Class}
		req.Header.Set(planHeader, admitted.Plan)
		req.Header.Set("X-InferShift-Route", limit.Route())
	}
	if decode != "" {
		req.Header.Set("X-Decode-Target", decode)
	}
	if handle != "" {
		req.Header.Set("X-KV-Handle", handle)
	}
	resp, err := p.transport.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 {
		resp.Body.Close()
		return nil, model.Fail(502, "engine-refused")
	}
	return resp, nil
}

type transfer struct {
	RequestID, Handle, Decode string
	Until                     int64
}

func (p *Plane) prefill(ctx context.Context, path Path, id string, payload []byte) (string, error) {
	step, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	resp, err := p.call(step, p.cfg.Backends[path.Target].URL+"/internal/prefill", id, path.Decode, "", payload)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	var t transfer
	now := p.now().Unix()
	if err != nil || len(raw) > 4096 || model.Decode(raw, &t) != nil || t.RequestID != id || t.Decode != path.Decode || !model.ID.MatchString(t.Handle) || t.Until <= now || t.Until > now+120 {
		return "", model.Fail(502, "invalid-transfer")
	}
	return t.Handle, nil
}

const maxResponse = 16 << 20

func (p *Plane) forward(ctx context.Context, w http.ResponseWriter, state *Snapshot, path Path, body Completion, admitted Trace) ([]byte, bool, error) {
	id := admitted.RequestID
	target := path.Target
	route := "/v1/completions"
	var payload []byte
	if body.chat != nil {
		route, payload = chatEndpoint, body.chat.payload
	} else {
		payload = model.Canonical(body)
	}
	handle := ""
	if err := p.verifiedPath(ctx, state, path); err != nil {
		return nil, false, err
	}
	var err error
	if path.Decode != "" {
		handle, err = p.prefill(ctx, path, id, payload)
		if err != nil {
			return nil, false, err
		}
		target = path.Decode
		if err = p.verifiedPath(ctx, state, path); err != nil {
			return nil, false, err
		}
	}
	resp, err := p.callBound(ctx, p.cfg.Backends[target].URL+route, id, "", handle, payload, &admitted)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	media, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if body.chat != nil {
		b := p.boundBackend(state, target)
		if !verifiedChat(resp.Header, b, body.chat.tokenizer) {
			return nil, false, model.Fail(502, "chat-binding-mismatch")
		}
		if body.Stream && media == "text/event-stream" {
			parser := chatStreamState{dispatch: body.chat, backend: b, limit: body.MaxTokens}
			return readEvents(w, resp.Body, parser.accept)
		}
		if !body.Stream && media == "application/json" {
			raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
			if err != nil || len(raw) > maxResponse || !body.chat.terminal(raw, b, body.MaxTokens) {
				return nil, false, model.Fail(502, "invalid-chat-completion")
			}
			return raw, false, nil
		}
		return nil, false, model.Fail(502, "invalid-response-type")
	}
	var raw []byte
	var wrote bool
	if body.Stream && media == "text/event-stream" {
		wrote, err = stream(w, resp.Body, p.cfg.Backends[target])
	} else if !body.Stream && media == "application/json" {
		raw, err = io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
		if err == nil && (len(raw) > maxResponse || !terminal(raw, p.cfg.Backends[target])) {
			err = model.Fail(502, "invalid-completion")
		}
	} else {
		return nil, false, model.Fail(502, "invalid-response-type")
	}
	if path.Decode != "" && resp.Header.Get("X-KV-Released") != id && resp.Trailer.Get("X-KV-Released") != id {
		err = model.Fail(502, "kv-unconfirmed")
	}
	return raw, wrote, err
}

func terminal(raw []byte, expected ...Backend) bool {
	valid, last := frame(raw, expected...)
	return valid && last
}

func frame(raw []byte, expected ...Backend) (bool, bool) {
	var data struct {
		Choices []struct {
			Text   *string `json:"text"`
			Reason string  `json:"finish_reason"`
		} `json:"choices"`
	}
	if (len(expected) > 0 && !expected[0].matchesResponse(raw)) || json.Unmarshal(raw, &data) != nil || len(data.Choices) != 1 || data.Choices[0].Text == nil {
		return false, false
	}
	reason := data.Choices[0].Reason
	last := reason == "stop" || reason == "length"
	return last || reason == "", last
}

func stream(w http.ResponseWriter, src io.Reader, expected ...Backend) (bool, error) {
	_, wrote, err := readEvents(w, src, func(data []byte) (bool, bool, bool) {
		valid, last := frame(data, expected...)
		return valid, last, false
	})
	return wrote, err
}

func streamHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
}

// Hold tool deltas and terminal evidence until FINISH and the durable receipt.
// Early text deltas still flush on receipt. A dropped stream never gets DONE.
func readEvents(w http.ResponseWriter, src io.Reader, accept func([]byte) (valid, complete, hold bool)) ([]byte, bool, error) {
	input := &io.LimitedReader{R: src, N: maxResponse + 1}
	scan := bufio.NewScanner(input)
	scan.Buffer(make([]byte, 4096), 1<<20)
	complete, done, wrote := false, false, false
	var pending bytes.Buffer
	for scan.Scan() {
		line := scan.Text()
		if input.N == 0 {
			return nil, wrote, model.Fail(502, "stream-too-large")
		}
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		if done || !strings.HasPrefix(line, "data:") {
			return nil, wrote, model.Fail(502, "invalid-stream")
		}
		raw := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if raw == "[DONE]" && complete {
			done = true
			continue
		}
		if complete {
			return nil, wrote, model.Fail(502, "invalid-stream")
		}
		valid, last, hold := accept([]byte(raw))
		if !valid {
			return nil, wrote, model.Fail(502, "invalid-stream")
		}
		complete = last
		event := "data: " + raw + "\n\n"
		if hold || pending.Len() > 0 {
			if pending.Len()+len(event) > 2<<20 {
				return nil, wrote, model.Fail(502, "tool-stream-too-large")
			}
			pending.WriteString(event)
			continue
		}
		if !wrote {
			streamHeaders(w)
		}
		n, err := io.WriteString(w, event)
		wrote = wrote || n > 0
		if err != nil {
			return nil, wrote, err
		}
		if err := http.NewResponseController(w).Flush(); err != nil {
			return nil, wrote, err
		}
	}
	if scan.Err() != nil || input.N == 0 || !complete || !done {
		return nil, wrote, model.Fail(502, "incomplete-stream")
	}
	return pending.Bytes(), wrote, nil
}
