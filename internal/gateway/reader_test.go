package gateway

import (
	"infershift/internal/testutil"
	"strings"
	"testing"
)

func TestSigningReaderIsReadOnly(t *testing.T) {
	serve, client := testutil.LocalTLS(t)
	peer := client("signer")
	base := serve((&Gateway{}).HandlerWithReader("spiffe://controller", "spiffe://ingress", "spiffe://signer", "spiffe://reconciler"))
	for _, op := range []string{"read", "read-batch", "renew", "renew-batch", "install", "install-batch", "drain", "check", "events", "closure", "pending"} {
		resp, err := peer.Post(base+"/internal/"+op, "application/json", strings.NewReader("{"))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		want := 403
		if op == "read" || op == "read-batch" {
			want = 400
		}
		if resp.StatusCode != want {
			t.Errorf("%s got %d, want %d", op, resp.StatusCode, want)
		}
	}
}
