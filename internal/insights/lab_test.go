package insights_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"infershift/internal/insights"
	"infershift/internal/lab"
	"infershift/internal/platform"
)

func TestSeedInsightsIntegratesExistingLabHistory(t *testing.T) {
	t.Chdir("../..")
	s, err := lab.Seed(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := lab.SeedInsights(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	insights.Register(mux, s)
	r := httptest.NewRequest("GET", "/v1/insights/costs?days=7", nil)
	a, err := (lab.Auth{}).Authenticate(r)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, platform.With(r, a, true))
	var bill insights.Costs
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &bill) != nil || bill.Micros == 0 || len(bill.Clusters) < 2 || bill.Clusters[0].Tokens == 0 {
		t.Fatal(w.Code, w.Body.String())
	}
}
