package identity

import (
	"crypto/ed25519"
	"crypto/rand"
	"github.com/golang-jwt/jwt/v5"
	"infershift/internal/control"
	"infershift/internal/governance"
	"infershift/internal/testutil"
	"testing"
	"time"
)

func TestVerifyBoundAuthorization(t *testing.T) {
	pub, key, _ := ed25519.GenerateKey(rand.Reader)
	now := time.Unix(5000, 0)
	s := &control.Service{DB: &testutil.Memory{}, Now: func() time.Time { return now }}
	a := control.Identity{Tenant: "team", Scope: "project", Role: "operator", Subject: "administrator"}
	_, err := governance.Save(t.Context(), s, a, governance.Change{RequestID: "first", Profile: governance.Profile{Organization: "org", Project: "project", Members: []governance.Member{{Subject: "sre", Role: "sre", External: "upstream-user"}}}})
	if err != nil {
		t.Fatal(err)
	}
	c := &Provider{Config: Config{Tenant: a.Tenant, Scope: a.Scope, Issuer: "https://sso.invalid", ClientID: "infershift", Bindings: []Binding{{External: "upstream-user", Subject: "sre", Role: "sre"}}}, service: s, pub: pub, method: "EdDSA"}
	claims := jwt.MapClaims{"sub": "upstream-user", "iss": c.Issuer, "aud": c.ClientID, "exp": 5200, "iat": 5000, "nonce": "one"}
	signed, err := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims).SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.verify(t.Context(), signed, "two"); err == nil {
		t.Fatal("nonce ignored")
	}
	session, err := c.verify(t.Context(), signed, "one")
	if err != nil || session.Actor.Subject != "sre" || session.Expires != 5200 {
		t.Fatal(session, err)
	}
	_, err = governance.Save(t.Context(), s, a, governance.Change{RequestID: "override", Profile: governance.Profile{Version: 1, Organization: "org", Project: "project", Members: []governance.Member{{Subject: "other", Role: "approver", External: "upstream-user"}}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.verify(t.Context(), signed, "one"); err == nil {
		t.Fatal("accepted mutable OIDC role binding")
	}
	now = now.Add(201 * time.Second)
	if _, err := c.verify(t.Context(), signed, "one"); err == nil {
		t.Fatal("expired")
	}
}
