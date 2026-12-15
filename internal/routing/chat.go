package routing

import (
	"context"
	"io"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"time"

	"infershift/internal/model"
)

type chatDispatch struct {
	payload                 []byte
	input                   int64
	tokenizer, plan, target string
	backend                 Backend
	policy                  toolPolicy
	usage                   bool
}

func (p *Plane) boundBackend(s *Snapshot, target string) Backend {
	b := p.cfg.Backends[target]
	for _, n := range s.Nodes {
		if n.ID == target {
			b.Revision = n.Revision
			break
		}
	}
	return b
}

func verifiedChat(h http.Header, b Backend, tokenizer string) bool {
	for k, want := range map[string]string{
		"X-Model-Version": b.Version, "X-Deployment-Revision": strconv.FormatInt(b.Revision, 10),
		"X-Tokenizer-Digest": tokenizer, "X-Chat-Template-Digest": b.Chat.TemplateDigest,
	} {
		if len(h.Values(k)) != 1 || h.Get(k) != want {
			return false
		}
	}
	return true
}

func (v *chatDispatch) permitted(p *Plane, state *Snapshot, paths []Path, maxPools int) []Path {
	if state.Plan != v.plan {
		return nil
	}
	paths = slices.DeleteFunc(paths, func(path Path) bool {
		if path.Decode != "" || maxPools == 1 && path.Target != v.target {
			return true
		}
		b := p.cfg.Backends[path.Target]
		return b.Chat == nil || *b.Chat != *v.backend.Chat || b.Version != v.backend.Version
	})
	first := slices.IndexFunc(paths, func(path Path) bool { return path.Target == v.target })
	if first < 0 || p.boundBackend(state, v.target).Revision != v.backend.Revision {
		return nil
	}
	// A re-ranked queue cannot silently replace the verified tokenizer target.
	head := paths[first]
	copy(paths[1:first+1], paths[:first])
	paths[0] = head
	return paths
}

func (p *Plane) prepareChat(ctx context.Context, w http.ResponseWriter, r *http.Request, id, subject string) (Completion, string, *Trace, error) {
	var out Completion
	c := p.cfg.Clients[subject]
	if !c.Chat {
		return out, "", nil, model.Fail(403, "chat-disabled")
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || len(r.Header.Values("Content-Type")) != 1 {
		return out, "", nil, model.Fail(400, "invalid-content-type")
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		return out, "", nil, model.Fail(400, "invalid-body")
	}
	req, policy, images, err := parseChat(raw, c)
	if err != nil {
		return out, "", nil, err
	}
	hash := requestHash(r, "chat", subject, req, c.TokenizerDigest)
	prev, err := p.prior(ctx, id, hash)
	if err != nil || prev != nil {
		return out, hash, prev, err
	}
	state, path, err := p.tokenizationPath(ctx, r, id, subject, c, *req.MaxTokens, &out.probed)
	if err != nil {
		return out, hash, nil, err
	}
	b := p.boundBackend(state, path.Target)
	req.Model = b.Chat.ServedModel
	v := &chatDispatch{payload: model.Canonical(req), tokenizer: c.TokenizerDigest, plan: state.Plan, target: path.Target, backend: b, policy: policy, usage: req.StreamOptions != nil && req.StreamOptions.IncludeUsage}
	if len(v.payload) > 1<<20 {
		return out, hash, nil, model.Fail(400, "oversized-chat")
	}
	stage, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := p.revalidate(stage, state, path); err != nil {
		return out, hash, nil, err
	}
	resp, err := p.call(stage, b.URL+"/tokenize", id, "", "", v.payload)
	if err != nil {
		return out, hash, nil, model.Fail(503, "tokenizer-unavailable")
	}
	defer resp.Body.Close()
	if !verifiedChat(resp.Header, b, c.TokenizerDigest) {
		return out, hash, nil, model.Fail(502, "chat-binding-mismatch")
	}
	tokens, err := readTokens(resp, c.TokenizerDigest)
	if err != nil {
		return out, hash, nil, err
	}
	// Reserve the full calibrated image allowance even if a tokenizer only
	// accounts for image placeholders.
	v.input = int64(len(tokens)) + int64(images)*b.Chat.ImageTokens
	if v.input > 1e6 || v.input+*req.MaxTokens > b.Chat.ContextTokens {
		return out, hash, nil, model.Fail(400, "chat-context-exceeded")
	}
	out.Model, out.MaxTokens, out.Stream, out.chat = c.Model, *req.MaxTokens, req.Stream, v
	return out, hash, nil, nil
}
