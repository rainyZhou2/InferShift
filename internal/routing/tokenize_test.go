package routing

import (
	"crypto/tls"
	"crypto/x509"
	"infershift/internal/model"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestTrustedTextTokenization(t *testing.T) {
	for _, drift := range []bool{true, false} {
		count := 0
		digest := model.Hash("site")
		p, _, snap := regionalFixture(t, func(r *http.Request) (*http.Response, error) {
			count++
			body, _ := io.ReadAll(r.Body)
			if r.URL.Path == "/tokenize" {
				if !strings.Contains(string(body), "字") {
					t.Fatal("prompt missing")
				}
				out := response(`{"count":3,"tokens":[1,2,3]}`)
				out.Header.Set("X-Tokenizer-Digest", digest)
				if drift {
					out.Header.Set("X-Tokenizer-Digest", model.Hash("changed"))
				}
				return out, nil
			}
			if strings.Contains(string(body), "字") || !strings.Contains(string(body), "[1,2,3]") {
				t.Fatal(string(body))
			}
			return response(`{"model":"chat","choices":[{"text":"ok","finish_reason":"stop"}]}`), nil
		}, false)
		uri, _ := url.Parse("spiffe://service/tenant")
		client := p.cfg.Clients[uri.String()]
		client.TokenizerDigest = digest
		p.cfg.Clients[uri.String()] = client
		for i := range snap.Nodes {
			snap.Nodes[i].TokenizerDigest = digest
		}
		if err := p.Apply(t.Context(), snap); err != nil {
			t.Fatal(err)
		}
		for i := range 2 {
			r := httptest.NewRequest("POST", "/v1/text/completions", strings.NewReader(`{"model":"chat","prompt":"字","max_tokens":8,"stream":false}`))
			r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{uri}}}}}
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Idempotency-Key", "text")
			w := httptest.NewRecorder()
			p.ServeHTTP(w, r)
			if drift {
				if w.Code != 502 || count != 1 {
					t.Fatal(w.Code, count)
				}
				break
			}
			if w.Code != 200+2*i || count != 2 {
				t.Fatal(w.Code, count, w.Body.String())
			}
		}
	}
}
