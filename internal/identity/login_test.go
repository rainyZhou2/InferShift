package identity_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"infershift/internal/api"
	"infershift/internal/control"
	"infershift/internal/governance"
	"infershift/internal/identity"
	"infershift/internal/model"
	"infershift/internal/testutil"
)

func TestLoginOverMutualTLS(t *testing.T) {
	var now, exchanges atomic.Int64
	now.Store(1700000000)
	s := &control.Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(now.Load(), 0) }}
	admin := control.Identity{Tenant: "team", Scope: "app", Subject: "admin", Role: "operator"}
	project := governance.Profile{Organization: "team", Project: "app", Enforced: true, Members: []governance.Member{
		{Subject: "admin", Role: "operator"}, {Subject: "reviewer", Role: "auditor", External: "user-1"},
	}}
	if _, err := governance.Save(t.Context(), s, admin, governance.Change{RequestID: "create", Profile: project}); err != nil {
		t.Fatal(err)
	}
	serve, client := testutil.LocalTLS(t)
	mux := http.NewServeMux()
	origin := serve(mux)
	callback := origin + "/auth/callback"
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	issuer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		exchanges.Add(1)
		if r.Method != "POST" || r.URL.Path != "/token" || r.ParseForm() != nil || r.PostForm.Get("client_id") != "shift" ||
			r.PostForm.Get("redirect_uri") != callback || r.PostForm.Get("grant_type") != "authorization_code" {
			t.Error("invalid code exchange")
			w.WriteHeader(400)
			return
		}
		parts := strings.Split(r.PostForm.Get("code"), ".")
		digest := sha256.Sum256([]byte(r.PostForm.Get("code_verifier")))
		if len(parts) != 3 || base64.RawURLEncoding.EncodeToString(digest[:]) != parts[0] {
			t.Error("invalid PKCE challenge")
			w.WriteHeader(400)
			return
		}
		claims := jwt.MapClaims{"iss": "https://" + r.Host, "sub": "user-1", "iat": now.Load(), "exp": now.Load() + 1800, "nonce": parts[1], "aud": "shift"}
		switch parts[2] {
		case "expired":
			claims["exp"] = now.Load()
		case "wrong-nonce":
			claims["nonce"] = "wrong"
		case "other-user":
			claims["sub"] = "unknown"
		case "missing-azp":
			claims["aud"] = []string{"shift", "other"}
		case "wrong-azp":
			claims["azp"] = "other"
		case "empty-azp":
			claims["azp"] = ""
		case "mixed-subject":
			claims["SUB"] = "other"
		}
		token, err := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims).SignedString(private)
		if err != nil {
			t.Error(err)
			w.WriteHeader(500)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch parts[2] {
		case "duplicate":
			fmt.Fprintf(w, `{"id_token":"invalid","id_token":%q}`, token)
		case "oversize":
			fmt.Fprintf(w, `{"id_token":%q}`, token)
			fmt.Fprint(w, strings.Repeat(" ", 65536))
		case "trailing":
			fmt.Fprintf(w, `{"id_token":%q}{}`, token)
		case "error":
			fmt.Fprintf(w, `{"error":"invalid_grant","id_token":%q}`, token)
		default:
			fmt.Fprintf(w, `{"id_token":%q,"expires_in":1800,"access_token":"unused","token_type":"Bearer"}`, token)
		}
	}))
	defer issuer.Close()
	roots := x509.NewCertPool()
	roots.AddCert(issuer.Certificate())
	cfg := identity.Config{Tenant: "team", Scope: "app", Issuer: issuer.URL, ClientID: "shift", AuthorizeURL: issuer.URL + "/authorize", TokenURL: issuer.URL + "/token", RedirectURL: callback, Bindings: []identity.Binding{{Subject: "reviewer", Role: "auditor", External: "user-1"}}}
	dir := t.TempDir()
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"oidc.json": model.Canonical(cfg), "oidc.pub": pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})} {
		if err := os.WriteFile(dir+"/"+name, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	p, err := identity.New(s, dir, roots)
	if err != nil {
		t.Fatal(err)
	}
	mux.Handle("/", api.Server{Service: s, OIDC: p}.Handler())
	browser, other := client("reviewer"), client("unrelated")
	for _, c := range []*http.Client{browser, other} {
		c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	request := func(t *testing.T, c *http.Client, path string, cookie *http.Cookie, want int) *http.Response {
		t.Helper()
		method := "GET"
		if path == "/auth/logout" {
			method = "POST"
		}
		req, err := http.NewRequestWithContext(t.Context(), method, origin+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-InferShift", "console")
		if cookie != nil {
			req.AddCookie(cookie)
		}
		response, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		io.Copy(io.Discard, response.Body)
		if response.StatusCode != want {
			t.Errorf("expected HTTP %d, got %d at %s", want, response.StatusCode, req.URL.Path)
		}
		return response
	}
	start := func(t *testing.T, mode string) (string, *http.Cookie) {
		t.Helper()
		response := request(t, browser, "/auth/start", nil, 302)
		valid, err := response.Location()
		if err != nil || !strings.HasPrefix(valid.String(), cfg.AuthorizeURL+"?") || len(response.Cookies()) != 1 {
			t.Fatal("missing redirect or cookie")
		}
		q := valid.Query()
		if q.Get("scope") != "openid" || q.Get("code_challenge_method") != "S256" || q.Get("nonce") == "" || q.Get("state") == "" || q.Get("redirect_uri") != callback {
			t.Fatal("invalid authorization request")
		}
		code := q.Get("code_challenge") + "." + q.Get("nonce") + "." + mode
		return "/auth/callback?state=" + q.Get("state") + "&code=" + code, response.Cookies()[0]
	}
	finish := func(path string, cookie *http.Cookie) *http.Cookie {
		t.Helper()
		response := request(t, browser, path, cookie, 303)
		for _, session := range response.Cookies() {
			if session.Name == "__Host-infershift" && session.HttpOnly && session.Secure && session.MaxAge == 900 && session.SameSite == http.SameSiteLaxMode {
				return session
			}
		}
		t.Fatal("missing certificate-bound session cookie")
		return nil
	}
	path, cookie := start(t, "success")
	request(t, other, path, cookie, 401)
	request(t, browser, path, &http.Cookie{Name: cookie.Name, Value: "invalid"}, 401)
	session := finish(path+"&iss="+url.QueryEscape(issuer.URL), cookie)
	request(t, browser, path, cookie, 401)
	if exchanges.Load() != 1 {
		t.Fatal("a replay or wrong certificate reached the issuer")
	}
	request(t, browser, "/v1/access", session, 200)
	request(t, other, "/v1/access", session, 401)
	request(t, browser, "/auth/logout", session, 204)
	request(t, browser, "/v1/access", session, 401)
	path, cookie = start(t, "success")
	now.Add(300)
	request(t, browser, path, cookie, 401)
	session = finish(start(t, "success"))
	now.Add(900)
	request(t, browser, "/v1/access", session, 401)
	for _, mode := range []string{"wrong-nonce", "expired", "other-user", "wrong-azp", "missing-azp", "empty-azp", "mixed-subject", "duplicate", "oversize", "trailing", "error"} {
		t.Run(mode, func(t *testing.T) {
			path, cookie := start(t, mode)
			request(t, browser, path, cookie, 401)
			request(t, browser, path, cookie, 401)
		})
	}
	for _, suffix := range []string{"&iss=https%3A%2F%2Fwrong.invalid", "&error=access_denied", "&iss=a&iss=b", "&bad=%xx"} {
		t.Run(suffix, func(t *testing.T) {
			path, cookie := start(t, "success")
			count := exchanges.Load()
			request(t, browser, path+suffix, cookie, 401)
			if exchanges.Load() != count {
				t.Fatal("ambiguous callback exchanged a code")
			}
		})
	}
	session = finish(start(t, "success"))
	project.Members[1].Disabled = true
	project.Version = 1
	if _, err := governance.Save(t.Context(), s, admin, governance.Change{RequestID: "disable", Profile: project}); err != nil {
		t.Fatal(err)
	}
	request(t, browser, "/v1/access", session, 401)
}
