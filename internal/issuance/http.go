// Package issuance transports references to committed plans between the
// dispatcher and an isolated issuer. No private key or raw signing input travels.
package issuance

import (
	"bytes"
	"context"
	"net/http"
	"time"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/transport"
)

const path = "/internal/issue"
const ack = "X-InferShift-Issuance"

func Handler(controller string, signer control.Signer) http.Handler {
	mux := http.NewServeMux()
	slots := make(chan struct{}, 16)
	// New publications must leave capacity for both renewal paths.
	// The shared limit still applies even if every request is a renewal.
	publications := make(chan struct{}, cap(slots)-2)
	mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
		fail := func(err error) { transport.Error(w, "", err) }
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 {
			fail(model.Fail(401, "unauthorized"))
			return
		}
		peers := r.TLS.VerifiedChains[0][0].URIs
		if len(peers) != 1 || controller == "" || peers[0].String() != controller {
			fail(model.Fail(403, "forbidden"))
			return
		}
		var q control.Issuance
		if err := transport.LimitedBody(w, r, &q, 4096); err != nil {
			fail(err)
			return
		}
		if q.Action != "renew" && q.Action != "lease" {
			select {
			case publications <- struct{}{}:
				defer func() { <-publications }()
			default:
				fail(model.Fail(429, "signer-busy"))
				return
			}
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			fail(model.Fail(429, "signer-busy"))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		if err := signer.Execute(ctx, q); err != nil {
			fail(err)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set(ack, model.Hash(q))
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

type Remote struct {
	Client *http.Client
	Origin string
}

func (r Remote) Execute(ctx context.Context, q control.Issuance) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.Origin+path, bytes.NewReader(model.Canonical(q)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || resp.Header.Get(ack) != model.Hash(q) {
		return model.Fail(503, "signer-unconfirmed")
	}
	return nil
}
