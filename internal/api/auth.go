package api

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"infershift/internal/governance"
	"net/http"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"infershift/internal/control"
	"infershift/internal/model"
)

type claims struct {
	jwt.RegisteredClaims
	Tenant  string `json:"tenant"`
	Scope   string `json:"scope"`
	Role    string `json:"role"`
	Binding struct {
		Thumbprint string `json:"x5t#S256"`
	} `json:"cnf"`
}

type Auth struct {
	PublicKey ed25519.PublicKey
	Issuer    string
}

func (a Auth) Authenticate(r *http.Request) (control.Identity, error) {
	denied := model.Fail(401, "unauthorized")
	header := r.Header.Values("Authorization")
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(header) != 1 || !strings.HasPrefix(header[0], "Bearer ") {
		return control.Identity{}, denied
	}
	cert := sha256.Sum256(r.TLS.VerifiedChains[0][0].Raw)
	var c claims
	token, err := jwt.ParseWithClaims(strings.TrimPrefix(header[0], "Bearer "), &c, func(*jwt.Token) (any, error) { return a.PublicKey, nil },
		jwt.WithValidMethods([]string{"EdDSA"}), jwt.WithExpirationRequired(), jwt.WithIssuedAt(), jwt.WithIssuer(a.Issuer), jwt.WithAudience("infershift"))
	if err != nil ||
		!token.Valid ||
		c.IssuedAt == nil ||
		c.ExpiresAt == nil ||
		c.ExpiresAt.Sub(c.IssuedAt.Time) > 15*time.Minute ||
		c.Binding.Thumbprint != base64.RawURLEncoding.EncodeToString(cert[:]) {
		return control.Identity{}, denied
	}
	if !model.ID.MatchString(c.Tenant) ||
		!model.ID.MatchString(c.Scope) ||
		!model.ID.MatchString(c.Subject) ||
		!governance.ValidRole(c.Role) {
		return control.Identity{}, model.Fail(403, "forbidden")
	}
	return control.Identity{Tenant: c.Tenant, Scope: c.Scope, Subject: c.Subject, Role: c.Role}, nil
}
