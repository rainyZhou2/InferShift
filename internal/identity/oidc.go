package identity

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"infershift/internal/control"
	"infershift/internal/governance"
	"infershift/internal/model"
	"infershift/internal/store"
	"infershift/internal/transport"
)

type Binding struct{ External, Subject, Role string }
type Config struct {
	Tenant, Scope, Issuer, ClientID, AuthorizeURL, TokenURL, RedirectURL string
	Bindings                                                             []Binding
}

func (p *Provider) trusts(m governance.Member) bool {
	for _, b := range p.Bindings {
		if b.External == m.External && b.Subject == m.Subject && b.Role == m.Role {
			return true
		}
	}
	return false
}

type Provider struct {
	Config
	service *control.Service
	pub     any
	method  string
	client  *http.Client
}
type session struct {
	Actor                 control.Identity
	Certificate, External string
	Expires               int64
}
type challenge struct {
	Verifier, Nonce, Certificate, Binding string
	Expires                               int64
}

const sessionCookie = "__Host-infershift"
const loginCookie = "__Host-infershift-login"

func New(s *control.Service, dir string, roots *x509.CertPool) (*Provider, error) {
	p := &Provider{service: s}
	raw, err := os.ReadFile(dir + "/oidc.json")
	if err != nil {
		return nil, err
	}
	if err := model.Decode(raw, &p.Config); err != nil {
		return nil, err
	}
	if !model.ID.MatchString(p.Scope) || !model.ID.MatchString(p.Tenant) || p.ClientID == "" {
		return nil, errors.New("invalid OIDC domain")
	}
	if len(p.Bindings) == 0 || len(p.Bindings) > 512 {
		return nil, errors.New("missing OIDC bindings")
	}
	subjects, externals := map[string]bool{}, map[string]bool{}
	for _, b := range p.Bindings {
		if !model.ID.MatchString(b.Subject) || !governance.ValidRole(b.Role) || b.External == "" || len(b.External) > 255 || subjects[b.Subject] || externals[b.External] {
			return nil, errors.New("invalid OIDC binding")
		}
		subjects[b.Subject] = true
		externals[b.External] = true
	}
	for _, uri := range []string{p.Issuer, p.AuthorizeURL, p.TokenURL, p.RedirectURL} {
		u, err := url.Parse(uri)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || uri == p.RedirectURL && u.Path != "/auth/callback" {
			return nil, errors.New("invalid OIDC origin")
		}
	}
	der, err := os.ReadFile(dir + "/oidc.pub")
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(der)
	if block == nil {
		return nil, errors.New("invalid issuer key")
	}
	p.pub, err = x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	switch k := p.pub.(type) {
	case ed25519.PublicKey:
		p.method = "EdDSA"
	case *rsa.PublicKey:
		if k.N.BitLen() < 2048 {
			return nil, errors.New("invalid issuer key")
		}
		p.method = "RS256"
	default:
		return nil, errors.New("unsupported issuer key")
	}
	p.client = &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}, MaxConnsPerHost: 8, IdleConnTimeout: time.Minute}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return p, nil
}

func (p *Provider) verify(ctx context.Context, raw, nonce string) (session, error) {
	var claims struct {
		jwt.RegisteredClaims
		Nonce      string `json:"nonce"`
		Authorized string `json:"azp"`
	}
	deny := model.Fail(401, "oidc-denied")
	tok, err := jwt.ParseWithClaims(raw, &claims, func(*jwt.Token) (any, error) { return p.pub, nil },
		jwt.WithValidMethods([]string{p.method}), jwt.WithStrictDecoding(), jwt.WithIssuer(p.Issuer),
		jwt.WithAudience(p.ClientID), jwt.WithExpirationRequired(), jwt.WithIssuedAt(), jwt.WithTimeFunc(p.service.Now))
	if err != nil || !tok.Valid || claims.Subject == "" || claims.IssuedAt == nil || claims.Nonce != nonce || nonce == "" {
		return session{}, deny
	}
	// RegisteredClaims uses case-insensitive struct decoding. Require exact
	// registered names on the signed wire object and reject duplicate claims.
	payload, err := base64.RawURLEncoding.DecodeString(strings.Split(raw, ".")[1])
	if err != nil {
		return session{}, deny
	}
	fields, err := transport.ProviderObject(bytes.NewReader(payload), 65536)
	if err != nil || fields["iss"] == nil || fields["sub"] == nil || fields["aud"] == nil ||
		fields["iat"] == nil || fields["exp"] == nil || fields["nonce"] == nil ||
		(len(claims.Audience) > 1 || fields["azp"] != nil || claims.Authorized != "") && claims.Authorized != p.ClientID {
		return session{}, deny
	}
	profile, err := store.Get[governance.Profile](ctx, p.service.DB, "project/"+p.Tenant+"/"+p.Scope+"/")
	if err != nil {
		return session{}, deny
	}
	for _, m := range profile.Members {
		if m.External == claims.Subject && !m.Disabled && p.trusts(m) {
			return session{Actor: control.Identity{Tenant: p.Tenant, Scope: p.Scope, Subject: m.Subject, Role: m.Role}, External: m.External, Expires: min(claims.ExpiresAt.Unix(), p.service.Now().Unix()+900)}, nil
		}
	}
	return session{}, deny
}

func (p *Provider) exchange(ctx context.Context, code, verifier string) (string, error) {
	form := url.Values{"grant_type": {"authorization_code"}, "code": {code}, "client_id": {p.ClientID}, "redirect_uri": {p.RedirectURL}, "code_verifier": {verifier}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.TokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	res, err := p.client.Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	var token string
	fields, err := transport.ProviderObject(res.Body, 65536)
	if res.StatusCode != 200 || err != nil || fields["error"] != nil || json.Unmarshal(fields["id_token"], &token) != nil || token == "" {
		return "", errors.New("token exchange rejected")
	}
	return token, nil
}

func cookie(w http.ResponseWriter, name, value string, age int) {
	http.SetCookie(w, &http.Cookie{Name: name, Value: value, MaxAge: age, Path: "/", Secure: true, HttpOnly: true, SameSite: http.SameSiteLaxMode})
}
func bind(raw string) string {
	b, _ := hex.DecodeString(governance.Fingerprint([]byte(raw))[7:])
	return base64.RawURLEncoding.EncodeToString(b)
}
