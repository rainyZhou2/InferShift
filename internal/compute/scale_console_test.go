package compute

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"infershift/internal/api"
	"infershift/internal/control"
	"infershift/internal/testutil"
	"infershift/internal/transport"
)

// Read the settled plan directly from the scale run's authoritative store.
// Keep browser startup outside the measured lease windows.
func verifyScaleConsole(t *testing.T, svc *control.Service, auditor control.Identity, id string, routes, ingresses int) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	v, err := svc.Execution(t.Context(), auditor, id)
	must(err)
	if v.State != "REVOKED" || len(v.Entries) != routes {
		t.Fatal(v.State, len(v.Entries))
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	must(err)
	serve, client := testutil.LocalTLS(t)
	handler := (api.Server{Service: svc, Auth: api.Auth{PublicKey: pub, Issuer: "scale"}}).Handler()
	web := filepath.Join("..", "..", "web")
	h, err := transport.WithConsole(handler, filepath.Join(web, "dist"))
	must(err)
	origin := serve(h)
	cert := client("auditor").Transport.(*http.Transport).TLSClientConfig.Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	must(err)
	dir := t.TempDir()
	must(os.WriteFile(filepath.Join(dir, "tls.key"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0600))
	must(os.WriteFile(filepath.Join(dir, "tls.crt"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}), 0600))
	thumb := sha256.Sum256(cert.Certificate[0])
	now := time.Now().Unix()
	claims := jwt.MapClaims{"iss": "scale", "aud": "infershift", "sub": auditor.Subject, "tenant": auditor.Tenant, "scope": auditor.Scope, "role": auditor.Role, "iat": now, "exp": now + 120, "cnf": map[string]string{"x5t#S256": base64.RawURLEncoding.EncodeToString(thumb[:])}}
	token, err := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims).SignedString(priv)
	must(err)
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", filepath.Join(web, "tests", "live.mjs"), origin, dir, "settled", id, strconv.Itoa(routes), strconv.Itoa(ingresses), v.Entries[routes-1].Route)
	cmd.Stdin = strings.NewReader(token)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("scale console: %v\n%s", err, out)
	}
	t.Logf("Chromium mTLS readback: %d distinct drained routes and %d shards exported", routes, ingresses)
}
