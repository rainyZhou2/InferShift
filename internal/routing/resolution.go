package routing

import (
	"bytes"
	"context"
	"errors"
	"infershift/internal/gateway"
	"infershift/internal/model"
	"infershift/internal/store"
	"infershift/internal/transport"
	"io"
	"net/http"
	"strings"
)

type Review struct {
	RequestID, TraceDigest, Engine, KV, Outcome string
	ReleaseDigest                               string `json:",omitempty"`
}

func (q Review) MatchesRelease(proof gateway.Closure) bool {
	return q.ReleaseDigest == "" || q.Outcome == "TERMINATED" &&
		q.ReleaseDigest == model.Hash([]any{proof.Route, proof.Plan, proof.GrantID, proof.Watermark})
}

type Resolution struct {
	Original Trace
	Review   Review
	Proof    gateway.Closure
	Reviewer string
	At       int64
}
type verifier interface {
	Closure(context.Context, gateway.Inquiry) (gateway.Closure, error)
}

func (r Remote) Closure(ctx context.Context, q gateway.Inquiry) (gateway.Closure, error) {
	var out gateway.Closure
	req, err := http.NewRequestWithContext(ctx, "POST", r.Gateway+"/internal/closure", bytes.NewReader(model.Canonical(q)))
	if err != nil {
		return out, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := r.Transport.RoundTrip(req)
	if err != nil {
		return out, err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 8193))
	if err != nil || res.StatusCode != 200 || len(raw) > 8192 || model.Decode(raw, &out) != nil {
		return out, model.Fail(409, "drain-unconfirmed")
	}
	return out, nil
}

func (p *Plane) resolve(ctx context.Context, q Review) (Resolution, error) {
	var out Resolution
	if !model.ID.MatchString(q.RequestID) || !model.Digest.MatchString(q.Engine) || !model.Digest.MatchString(q.KV) || !model.Digest.MatchString(q.TraceDigest) || (q.Outcome != "TERMINATED" && q.Outcome != "NOT_EXECUTED") {
		return out, model.Fail(400, "invalid-review")
	}
	key := p.cfg.Domain + q.RequestID
	if old, err := store.Get[Resolution](ctx, p.db, "resolution/"+key); err == nil {
		if old.Review != q {
			return out, model.Fail(409, "review-conflict")
		}
		return old, nil
	} else if !errors.Is(err, store.Missing) {
		return out, err
	}
	v, err := store.Get[record](ctx, p.db, "request/"+key)
	if err != nil {
		return out, err
	}
	t := v.Trace
	if t.RequestID != q.RequestID || model.Hash(t) != q.TraceDigest || (t.State != "STARTING" && t.State != "HOLD") {
		return out, model.Fail(409, "attempt-changed")
	}
	check, ok := p.gate.(verifier)
	if !ok {
		return out, model.Fail(503, "verification-unavailable")
	}
	inquiry := gateway.Inquiry{Route: p.cfg.Ingress + "/" + t.Pool + "/" + t.Class, Plan: t.Plan, RequestID: t.RequestID}
	proof, err := check.Closure(ctx, inquiry)
	if err != nil {
		return out, err
	}
	if proof.Inquiry != inquiry || proof.Watermark <= t.At || !model.Digest.MatchString(proof.Drain) || !model.ID.MatchString(proof.GrantID) || !q.MatchesRelease(proof) {
		return out, model.Fail(409, "unconfirmed-ticket")
	}
	switch proof.Outcome {
	case "NOT_ADMITTED":
		if q.Outcome != "NOT_EXECUTED" || proof.Ticket != "" {
			return out, model.Fail(409, "no-ticket")
		}
	case "RECONCILED", "FINISHED":
		if !model.Digest.MatchString(proof.Ticket) || proof.Outcome == "FINISHED" && q.Outcome != "TERMINATED" {
			return out, model.Fail(409, "invalid-ticket")
		}
	default:
		return out, model.Fail(409, "invalid-ticket")
	}
	out = Resolution{Original: t, Review: q, Proof: proof, At: p.now().Unix(), Reviewer: p.cfg.OperatorURI}
	err = store.Update(ctx, p.db, func(tx *store.Tx) error {
		var old Resolution
		if err := tx.Read("resolution/"+key, &old); err == nil {
			if old.Review != q {
				return model.Fail(409, "review-conflict")
			}
			out = old
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		var current record
		if err := tx.Read("request/"+key, &current); err != nil {
			return err
		}
		if current != v {
			return model.Fail(409, "attempt-changed")
		}
		current.Trace.State = "RECONCILED"
		current.Trace.Reason = q.Outcome
		tx.Put("resolution/"+key, out)
		tx.Put("request/"+key, current)
		tx.Put(traceKey(p.cfg.Domain, t), current.Trace)
		return nil
	})
	return out, err
}

type pendingPage struct {
	Rows  []Trace
	After string
}

func (p *Plane) pending(ctx context.Context, after string) (pendingPage, error) {
	out := pendingPage{Rows: []Trace{}}
	if after != "" && !model.ID.MatchString(after) {
		return out, model.Fail(400, "invalid-cursor")
	}
	prefix := "request/" + p.cfg.Domain
	start := ""
	if after != "" {
		start = prefix + after
	}
	keys, err := p.db.Scan(ctx, prefix, start, 101)
	if err != nil {
		return out, err
	}
	if len(keys) > 100 {
		keys = keys[:100]
		out.After = strings.TrimPrefix(keys[99], prefix)
	}
	rows, err := store.Many[record](ctx, p.db, "", keys)
	if err != nil {
		return out, err
	}
	for _, k := range keys {
		t := rows[k].Trace
		if t.State == "STARTING" || t.State == "HOLD" {
			out.Rows = append(out.Rows, t)
		}
	}
	return out, nil
}
func (p *Plane) reviews(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	var value any
	var err error
	switch r.Method {
	case "POST":
		var q Review
		if err = transport.Body(w, r, &q); err == nil {
			value, err = p.resolve(ctx, q)
		}
	case "GET":
		query := r.URL.Query()
		if query.Has("attempt") {
			id := query.Get("attempt")
			if len(query) != 1 || len(query["attempt"]) != 1 || !model.ID.MatchString(id) {
				err = model.Fail(400, "invalid-id")
			} else {
				var row record
				row, err = store.Get[record](ctx, p.db, "request/"+p.cfg.Domain+id)
				value = row.Trace
			}
		} else if id := query.Get("id"); id != "" {
			if !model.ID.MatchString(id) {
				err = model.Fail(400, "invalid-id")
			} else {
				value, err = store.Get[Resolution](ctx, p.db, "resolution/"+p.cfg.Domain+id)
			}
		} else {
			value, err = p.pending(ctx, r.URL.Query().Get("after"))
		}
	default:
		err = model.Fail(405, "invalid-method")
	}
	if err != nil {
		transport.Error(w, "", err)
		return
	}
	transport.JSON(w, 200, value)
}
