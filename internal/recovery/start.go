package recovery

import (
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"infershift/internal/model"
	"infershift/internal/transport"
)

type Startup struct {
	Fence                         []byte
	Reviewer, Report, KeyID, Site string
	Trust                         int64
}

func (r Startup) Verify(report, approval []byte, reviewer, issuer ed25519.PublicKey) error {
	invalid := errors.New("invalid recovery review")
	var tree map[string]any
	var proof map[string]string
	if model.Decode(report, &tree) != nil || model.Decode(approval, &proof) != nil || len(proof) != 4 {
		return invalid
	}
	var root struct {
		Fences    map[string]string `json:"writer_fences"`
		Format    int               `json:"format"`
		Operator  string            `json:"operator"`
		Action    string            `json:"action"`
		Expansion *bool             `json:"allow_expansion"`
		Sites     []string          `json:"sites"`
		Issues    []string          `json:"issues"`
		Floor     int64             `json:"trust_floor"`
		Trust     int64             `json:"next_trust"`
		KeyID     string            `json:"next_key_id"`
		Key       string            `json:"next_key"`
	}
	if json.Unmarshal(report, &root) != nil || root.Format != 1 || root.Expansion == nil || *root.Expansion ||
		root.Action != "ISOLATED_RESTORE" && root.Action != "TIGHTEN_ONLY" || root.Issues == nil || len(root.Issues) != 0 ||
		!model.ID.MatchString(r.Reviewer) || !model.ID.MatchString(root.Operator) || root.Operator == r.Reviewer ||
		root.Floor < 1 || root.Trust <= root.Floor || root.Trust != r.Trust || root.KeyID != r.KeyID ||
		len(root.Sites) == 0 || r.Site != "" && !slices.Contains(root.Sites, r.Site) {
		return invalid
	}
	if !r.isolated(root.Fences, root.Sites) {
		return invalid
	}
	if len(reviewer) != ed25519.PublicKeySize || len(issuer) != ed25519.PublicKeySize || reviewer.Equal(issuer) {
		return invalid
	}
	der, err := x509.MarshalPKIXPublicKey(issuer)
	if err != nil || root.Key != fmt.Sprintf("sha256:%x", sha256.Sum256(der)) || r.Report != model.Hash(tree) ||
		proof["report"] != r.Report || proof["context"] != "InferShift/recovery/v1" || proof["reviewer"] != r.Reviewer {
		return invalid
	}
	signature, err := base64.StdEncoding.Strict().DecodeString(proof["signature"])
	delete(proof, "signature")
	if err != nil || !ed25519.Verify(reviewer, []byte(model.Hash(proof)), signature) {
		return invalid
	}
	return nil
}

func TightenOnly(next http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /", next)
	mux.Handle("POST /v1/plans/{plan}/transitions", next)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		transport.Error(w, r.Header.Get("Idempotency-Key"), model.Fail(403, "recovery-tighten-only"))
	})
	return mux
}

func (r Startup) isolated(fences map[string]string, sites []string) bool {
	var proof struct {
		Site     string `json:"site"`
		Trust    int64  `json:"next_trust"`
		Isolated bool   `json:"old_writers_isolated"`
		Evidence string `json:"evidence"`
		Verifier string `json:"verified_by"`
	}
	site := r.Site
	if site == "" {
		site = "control"
	}
	seen := map[string]bool{}
	for _, id := range append(sites, "control") {
		if seen[id] || !model.ID.MatchString(id) || !model.Digest.MatchString(fences[id]) {
			return false
		}
		seen[id] = true
	}
	return len(fences) == len(seen) && fences[site] == fmt.Sprintf("sha256:%x", sha256.Sum256(r.Fence)) &&
		model.Decode(r.Fence, &proof) == nil && proof.Isolated && proof.Site == site && proof.Trust == r.Trust &&
		model.Digest.MatchString(proof.Evidence) && model.ID.MatchString(proof.Verifier)
}
