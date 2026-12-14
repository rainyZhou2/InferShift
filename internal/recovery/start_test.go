package recovery

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"infershift/internal/model"
)

func TestRestoreRejectsUnreviewedRootsAndExpansion(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	issuer, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(issuer)
	if err != nil {
		t.Fatal(err)
	}
	report := map[string]any{"format": 1, "operator": "owner", "action": "TIGHTEN_ONLY", "allow_expansion": false, "issues": []string{}, "sites": []string{"east"}, "trust_floor": 1, "next_trust": 2, "next_key_id": "current", "next_key": fmt.Sprintf("sha256:%x", sha256.Sum256(der))}
	statement := map[string]string{"context": "InferShift/recovery/v1", "reviewer": "independent", "report": model.Hash(report)}
	statement["signature"] = base64.StdEncoding.EncodeToString(ed25519.Sign(key, []byte(model.Hash(statement))))
	rule := Startup{Reviewer: "independent", Report: model.Hash(report), Trust: 2, KeyID: "current", Site: "east"}
	check := func(pass bool) {
		t.Helper()
		err := rule.Verify(model.Canonical(report), model.Canonical(statement), pub, issuer)
		if pass != (err == nil) {
			t.Fatalf("expected verified=%t, err=%v", pass, err)
		}
	}
	check(false)
	fence := model.Canonical(map[string]any{"site": "east", "next_trust": 2, "verified_by": "siteadmin", "old_writers_isolated": true, "evidence": model.Hash("evidence")})
	report["writer_fences"] = map[string]string{"control": model.Hash("control"), "east": fmt.Sprintf("sha256:%x", sha256.Sum256(fence))}
	rule.Report = model.Hash(report)
	statement["report"] = rule.Report
	delete(statement, "signature")
	statement["signature"] = base64.StdEncoding.EncodeToString(ed25519.Sign(key, []byte(model.Hash(statement))))
	check(false)
	rule.Fence = fence
	check(true)
	rule.Fence = append(fence, ' ')
	check(false)
	rule.Fence = fence
	rule.Trust = 1
	check(false)
	rule.Trust = 2
	rule.Site = "absent"
	check(false)
	rule.Site = "east"
	rule.KeyID = "previous"
	check(false)
	rule.KeyID = "current"
	report["allow_expansion"] = true
	check(false)
	report["allow_expansion"] = false
	statement["signature"] = base64.StdEncoding.EncodeToString(make([]byte, 64))
	check(false)
}
func TestRecoveryHTTPRejectsNonProtectiveChanges(t *testing.T) {
	h := TightenOnly(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	for _, tc := range []struct {
		method, path string
		want         int
	}{
		{"POST", "/v1/evaluations", 403}, {"POST", "/v1/workflows", 403}, {"POST", "/v1/clusters", 403}, {"GET", "/v1/checks", 204}, {"POST", "/v1/plans/x/transitions", 204},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.want {
			t.Error(tc, w.Code)
		}
	}
}
