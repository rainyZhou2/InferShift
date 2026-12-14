package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/transport"
)

func (g *Gateway) Handler(controller, ingress string, reconciler ...string) http.Handler {
	return g.HandlerWithReader(controller, ingress, "", reconciler...)
}

// HandlerWithReader lets the independent signer verify installed state. Its
// identity never confers installation, renewal, drain or admission rights.
func (g *Gateway) HandlerWithReader(controller, ingress, reader string, reconciler ...string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/{method}", func(w http.ResponseWriter, r *http.Request) {
		fail := func(err error) { transport.Error(w, "", err) }
		method := r.PathValue("method")
		expected := controller
		if method == "closure" || method == "events" || method == "check" {
			expected = ingress
		}
		if method == "drain" || method == "pending" {
			if len(reconciler) != 1 || reconciler[0] == "" || reconciler[0] == controller || reconciler[0] == ingress {
				fail(model.Fail(403, "reconciliation-disabled"))
				return
			}
			expected = reconciler[0]
		}
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 {
			fail(model.Fail(401, "unauthorized"))
			return
		}
		uris := r.TLS.VerifiedChains[0][0].URIs
		canRead := (method == "read" || method == "read-batch") && reader != "" && len(uris) == 1 && uris[0].String() == reader
		if len(uris) != 1 || uris[0].String() != expected && !canRead {
			fail(model.Fail(403, "forbidden"))
			return
		}
		var receipt authority.Receipt
		var err error
		switch method {
		case "install-batch":
			serveBatch(w, r, g.InstallBatch)
			return
		case "read-batch":
			serveBatch(w, r, g.ReadBatch)
			return
		case "renew-batch":
			serveBatch(w, r, g.RenewBatch)
			return
		case "install":
			var grant authority.Grant
			if err = transport.Body(w, r, &grant); err == nil {
				receipt, err = g.Install(r.Context(), grant)
			}
		case "renew":
			var lease authority.Lease
			if err = transport.Body(w, r, &lease); err == nil {
				receipt, err = g.Renew(r.Context(), lease)
			}
		case "read":
			var l model.Limit
			if err = transport.Body(w, r, &l); err == nil {
				receipt, err = g.Read(r.Context(), l)
			}
		case "closure":
			var q Inquiry
			if err = transport.Body(w, r, &q); err == nil {
				var out Closure
				out, err = g.Closure(r.Context(), q)
				if err == nil {
					transport.JSON(w, 200, out)
					return
				}
			}
		case "check":
			var p Probe
			if err = transport.Body(w, r, &p); err == nil {
				err = g.Check(r.Context(), p)
			}
			if err == nil {
				w.WriteHeader(204)
				return
			}
		case "pending":
			var input struct{ Route string }
			if err = transport.Body(w, r, &input); err == nil {
				var out Pending
				out, err = g.Pending(r.Context(), input.Route)
				if err == nil {
					transport.JSON(w, 200, out)
					return
				}
			}
		case "drain":
			var proof DrainProof
			if err = transport.Body(w, r, &proof); err == nil {
				err = g.Reconcile(r.Context(), proof)
			}
			if err == nil {
				w.WriteHeader(204)
				return
			}
		case "events":
			var e Event
			if err = transport.Body(w, r, &e); err == nil {
				err = g.Handle(r.Context(), e)
			}
			if err == nil {
				w.WriteHeader(http.StatusNoContent)
				return
			}
		default:
			err = model.Fail(404, "not-found")
		}
		if err != nil {
			fail(err)
			return
		}
		transport.JSON(w, 200, receipt)
	})
	return mux
}

func serveBatch[T any](w http.ResponseWriter, r *http.Request, call func(context.Context, []T) ([]authority.Receipt, error)) {
	var items []T
	if err := transport.LimitedBody(w, r, &items, 128<<10); err != nil {
		transport.Error(w, "", err)
		return
	}
	rows, err := call(r.Context(), items)
	if err != nil {
		transport.Error(w, "", err)
		return
	}
	// The batch envelope is unsigned. The receiver strictly decodes it
	// and checks each receipt against its canonical grant digest.
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rows)
}

type Remote struct {
	Client *http.Client
	URLs   map[string]string
}

func (r Remote) request(ctx context.Context, ingress, path string, body any) (authority.Receipt, error) {
	var result authority.Receipt
	err := r.call(ctx, ingress, path, body, &result)
	return result, err
}

func (r Remote) call(ctx context.Context, ingress, path string, body, result any) error {
	url, ok := r.URLs[ingress]
	if !ok {
		return model.Fail(422, "capability-missing")
	}
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/internal/"+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	if err != nil || len(b) > 65536 || resp.StatusCode != 200 || model.Decode(b, result) != nil {
		return model.Fail(503, "gateway-unconfirmed")
	}
	return nil
}

func (r Remote) Install(ctx context.Context, g authority.Grant) (authority.Receipt, error) {
	return r.request(ctx, g.Audience, "install", g)
}

func (r Remote) Read(ctx context.Context, l model.Limit) (authority.Receipt, error) {
	return r.request(ctx, l.Ingress, "read", l)
}

func requestBatch[T authority.Grant | authority.Lease | model.Limit](ctx context.Context, r Remote, method string, items []T) ([]authority.Receipt, error) {
	ingress, routes, err := batchRoutes(items)
	if err != nil {
		return nil, err
	}
	var rows []authority.Receipt
	if err := r.call(ctx, ingress, method, items, &rows); err != nil {
		return nil, err
	}
	unconfirmed := model.Fail(503, "gateway-unconfirmed")
	if len(rows) != len(routes) {
		return nil, unconfirmed
	}
	for i, row := range rows {
		if row.Limit.Route() != routes[i] || !model.Digest.MatchString(row.Digest) {
			return nil, unconfirmed
		}
		switch v := any(items[i]).(type) {
		case authority.Grant:
			if !row.Matches(v) {
				return nil, unconfirmed
			}
		case authority.Lease:
			if row.Frozen || row.Drained || row.Digest != v.Digest || row.Group != v.Group || row.LeaseUntil < v.Until {
				return nil, unconfirmed
			}
		}
	}
	return rows, nil
}

func (r Remote) InstallBatch(ctx context.Context, grants []authority.Grant) ([]authority.Receipt, error) {
	return requestBatch(ctx, r, "install-batch", grants)
}

func (r Remote) ReadBatch(ctx context.Context, limits []model.Limit) ([]authority.Receipt, error) {
	return requestBatch(ctx, r, "read-batch", limits)
}

func (r Remote) RenewBatch(ctx context.Context, leases []authority.Lease) ([]authority.Receipt, error) {
	return requestBatch(ctx, r, "renew-batch", leases)
}
