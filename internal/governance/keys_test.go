package governance

import (
	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/testutil"
	"net/http/httptest"
	"testing"
	"time"
)

func TestKeyBoundToCertificateAndRevocable(t *testing.T) {
	now := int64(600)
	s := &control.Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(now, 0) }}
	secret := model.NewID() + model.NewID()
	a := owner()
	k := KeyChange{RequestID: "grant", Action: "ISSUE", ID: "k1", Subject: "obs", Role: "observer", Expires: 700, Certificate: Fingerprint([]byte("leaf")), Digest: Fingerprint([]byte(secret))}
	ctx := t.Context()
	if err := ChangeKey(ctx, s, a, k); err != nil {
		t.Fatal(err)
	}
	token := "isk.team.chat-prod.k1." + secret
	if _, err := ResolveKey(ctx, s, token, "bad"); err == nil {
		t.Fatal("different client")
	}
	if actor, err := ResolveKey(ctx, s, token, k.Certificate); err != nil || actor.Subject != "obs" {
		t.Fatal(actor, err)
	}
	now = 701
	if _, err := ResolveKey(ctx, s, token, k.Certificate); err == nil {
		t.Fatal("expired")
	}
	now = 650
	k.Action = "REVOKE"
	k.RequestID = "delete"
	if err := ChangeKey(ctx, s, a, k); err != nil {
		t.Fatal(err)
	}
	if _, err := ResolveKey(ctx, s, token, k.Certificate); err == nil {
		t.Fatal("revoked")
	}
}

func TestFindIssuedCredentialAfterLostResponse(t *testing.T) {
	s := &control.Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(600, 0) }}
	a := owner()
	for _, id := range []string{"known", "other", "known2"} {
		k := KeyChange{RequestID: "issue-" + id, Action: "ISSUE", ID: id, Subject: "obs", Role: "observer", Expires: 700, Certificate: Fingerprint([]byte("leaf")), Digest: Fingerprint([]byte("secret"))}
		if err := ChangeKey(t.Context(), s, a, k); err != nil {
			t.Fatal(err)
		}
	}
	v, err := readView(httptest.NewRequest("GET", "/v1/access?credential=known", nil), s, a)
	if err != nil || len(v.Credentials) != 1 || v.Credentials[0].ID != "known" {
		t.Fatal(v.Credentials, err)
	}
}
